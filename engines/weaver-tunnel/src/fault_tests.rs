// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    AuthCause, ConfigFault, ConnectCause, HopFault, Http3Cause, NoopTunnelObserver, SessionFault,
    SshTunnelProvider, TunnelProvider, WireGuardCause, parse_key, public_key_of,
    test_support::{CLIENT_ED25519_PEM_WITH_PASSPHRASE, ECDSA_P256_PEM, spec_for},
    transport::{TransportKind, TransportProxy, hop_before},
    validate_private_key, validate_wireguard_keys,
};
use base64::Engine;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

const WAIT: Duration = Duration::from_secs(30);

fn proxy(kind: TransportKind, credentials: Option<(&str, &str)>) -> TransportProxy {
    TransportProxy {
        kind,
        host: "unresolved.invalid".into(),
        port: 1,
        username: credentials.map(|(user, _)| user.into()),
        password: credentials.map(|(_, pass)| pass.into()),
    }
}

// What a proxy that answers `script` to everything it is sent comes to,
// asked for news.example:563.
async fn answered(proxy: &TransportProxy, script: &[u8]) -> ProxyFault {
    answered_for(proxy, "news.example", script).await
}

async fn answered_for(proxy: &TransportProxy, host: &str, script: &[u8]) -> ProxyFault {
    let (mut client, mut server) = tokio::io::duplex(4096);
    server.write_all(script).await.unwrap();
    server.shutdown().await.unwrap();
    let error = proxy.negotiate(&mut client, host, 563).await.unwrap_err();
    drop(server);
    classify(&error, WAIT)
}

fn socks() -> TransportProxy {
    proxy(TransportKind::Socks5, None)
}

fn http() -> TransportProxy {
    proxy(TransportKind::HttpConnect, None)
}

fn target(target: &str) -> String {
    target.to_owned()
}

#[tokio::test]
async fn a_socks_proxy_that_wants_credentials_says_so() {
    assert_eq!(
        answered(&socks(), &[5, 255]).await,
        ProxyFault::AuthRequired
    );
}

#[tokio::test]
async fn a_socks_proxy_that_takes_no_credentials_says_to_remove_them() {
    let proxy = proxy(TransportKind::Socks5, Some(("user", "pass")));
    assert_eq!(answered(&proxy, &[5, 0]).await, ProxyFault::AuthUnsupported);
}

#[tokio::test]
async fn a_socks_proxy_that_rejects_credentials_says_so() {
    let proxy = proxy(TransportKind::Socks5, Some(("user", "pass")));
    assert_eq!(
        answered(&proxy, &[5, 2, 1, 1]).await,
        ProxyFault::CredentialsRejected
    );
}

#[tokio::test]
async fn socks_credentials_too_long_to_send_are_named() {
    let long = "u".repeat(256);
    let proxy = proxy(TransportKind::Socks5, Some((&long, "pass")));
    assert_eq!(
        answered(&proxy, &[5, 2]).await,
        ProxyFault::CredentialsInvalid
    );
}

#[tokio::test]
async fn a_socks_proxy_that_hangs_up_during_sign_in_says_so() {
    let proxy = proxy(TransportKind::Socks5, Some(("user", "pass")));
    assert_eq!(
        answered(&proxy, &[5, 2]).await,
        ProxyFault::ClosedDuringSignIn
    );
}

#[tokio::test]
async fn a_server_that_is_not_a_socks_proxy_is_named() {
    assert_eq!(
        answered(&socks(), b"HTTP/1.1 400 Bad Request\r\n\r\n").await,
        ProxyFault::NotAProxy {
            protocol: ProxyProtocol::Socks5
        }
    );
    assert_eq!(
        answered(&socks(), &[5, 0, 9, 9, 9, 9]).await,
        ProxyFault::NotAProxy {
            protocol: ProxyProtocol::Socks5
        }
    );
}

#[tokio::test]
async fn a_proxy_that_closes_before_answering_says_so() {
    assert_eq!(answered(&socks(), &[]).await, ProxyFault::ConnectionClosed);
    assert_eq!(answered(&http(), &[]).await, ProxyFault::ConnectionClosed);
}

#[tokio::test]
async fn a_socks_reply_names_what_became_of_the_destination() {
    let reply = |code: u8| [5, 0, 5, code, 0, 1];
    assert_eq!(
        answered(&socks(), &reply(5)).await,
        ProxyFault::DestinationRefused {
            target: target("news.example:563")
        }
    );
    assert_eq!(
        answered(&socks(), &reply(2)).await,
        ProxyFault::DestinationForbidden {
            target: target("news.example:563")
        }
    );
    assert_eq!(
        answered(&socks(), &reply(4)).await,
        ProxyFault::DestinationUnreachable {
            target: target("news.example:563"),
            reply: Unopened::Proxy(Reply::Socks(4))
        }
    );
    assert_eq!(
        answered(&socks(), &reply(1)).await,
        ProxyFault::DestinationUnreachable {
            target: target("news.example:563"),
            reply: Unopened::Proxy(Reply::Socks(1))
        }
    );
}

#[tokio::test]
async fn an_ipv6_destination_is_named_in_brackets() {
    assert_eq!(
        answered_for(&socks(), "2001:db8::1", &[5, 0, 5, 5, 0, 1]).await,
        ProxyFault::DestinationRefused {
            target: target("[2001:db8::1]:563")
        }
    );
    assert_eq!(
        answered_for(&http(), "2001:db8::1", b"HTTP/1.1 403 Forbidden\r\n\r\n").await,
        ProxyFault::DestinationForbidden {
            target: target("[2001:db8::1]:563")
        }
    );
}

#[tokio::test]
async fn an_http_proxy_that_wants_credentials_says_so() {
    let required = b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n";
    assert_eq!(answered(&http(), required).await, ProxyFault::AuthRequired);
    let proxy = proxy(TransportKind::HttpConnect, Some(("user", "pass")));
    assert_eq!(
        answered(&proxy, required).await,
        ProxyFault::CredentialsRejected
    );
}

#[tokio::test]
async fn an_http_status_names_what_the_proxy_did() {
    assert_eq!(
        answered(&http(), b"HTTP/1.1 403 Forbidden\r\n\r\n").await,
        ProxyFault::DestinationForbidden {
            target: target("news.example:563")
        }
    );
    assert_eq!(
        answered(&http(), b"HTTP/1.1 405 Method Not Allowed\r\n\r\n").await,
        ProxyFault::ConnectRefused { status: 405 }
    );
    assert_eq!(
        answered(&http(), b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await,
        ProxyFault::DestinationUnreachable {
            target: target("news.example:563"),
            reply: Unopened::Proxy(Reply::Http(502))
        }
    );
    assert_eq!(
        answered(&http(), b"HTTP/1.1 504 Gateway Timeout\r\n\r\n").await,
        ProxyFault::DestinationTimedOut {
            target: target("news.example:563")
        }
    );
}

#[tokio::test]
async fn a_server_that_is_not_an_http_proxy_is_named() {
    assert_eq!(
        answered(&http(), b"SSH-2.0-OpenSSH_9.9\r\n\r\n").await,
        ProxyFault::NotAProxy {
            protocol: ProxyProtocol::Http
        }
    );
}

#[test]
fn the_hop_before_a_proxy_is_read_back() {
    let error = |reply| hop_before("192.0.2.2", 8080, reply);
    assert_eq!(
        classify(&error(Reply::Socks(5)), WAIT),
        ProxyFault::DestinationRefused {
            target: target("192.0.2.2:8080")
        }
    );
    assert_eq!(
        classify(&error(Reply::Silent), WAIT),
        ProxyFault::DestinationTimedOut {
            target: target("192.0.2.2:8080")
        }
    );
    assert_eq!(
        classify(&error(Reply::Http(503)), WAIT),
        ProxyFault::DestinationUnreachable {
            target: target("192.0.2.2:8080"),
            reply: Unopened::Proxy(Reply::Http(503))
        }
    );
}

#[test]
fn an_operating_system_error_is_read_by_its_number() {
    #[cfg(unix)]
    use libc::{ECONNREFUSED, ECONNRESET, EHOSTUNREACH, ENETDOWN, ENETUNREACH, EPIPE, ETIMEDOUT};
    #[cfg(windows)]
    use windows_sys::Win32::Networking::WinSock::{
        WSAECONNREFUSED as ECONNREFUSED, WSAECONNRESET as ECONNRESET,
        WSAEHOSTUNREACH as EHOSTUNREACH, WSAENETDOWN as ENETDOWN, WSAENETUNREACH as ENETUNREACH,
        WSAETIMEDOUT as ETIMEDOUT,
    };
    #[cfg(windows)]
    const EPIPE: i32 = windows_sys::Win32::Foundation::ERROR_BROKEN_PIPE as i32;

    let cases = [
        (ECONNREFUSED, ProxyFault::ConnectionRefused),
        (EHOSTUNREACH, ProxyFault::HostUnreachable),
        (ENETUNREACH, ProxyFault::NetworkUnreachable),
        (ENETDOWN, ProxyFault::NetworkUnreachable),
        (ETIMEDOUT, ProxyFault::TimedOut { seconds: 30 }),
        (ECONNRESET, ProxyFault::ConnectionClosed),
        (EPIPE, ProxyFault::ConnectionClosed),
    ];
    for (number, expected) in cases {
        let error = io::Error::from_raw_os_error(number);
        assert_eq!(from_io(&error, WAIT), expected, "{error}");
        // However it was carried.
        let wrapped = HopFault::Io(io::Error::from_raw_os_error(number)).engine();
        assert_eq!(classify(&wrapped, WAIT), expected, "{wrapped}");
        let ssh = TunnelError::Connect {
            host: "ssh.example".into(),
            port: 22,
            cause: ConnectCause::Io {
                kind: error.kind(),
                code: Some(number),
            },
        };
        assert_eq!(classify(&ssh, WAIT), expected, "{ssh}");
    }
}

#[test]
fn a_name_lookup_that_found_nothing_is_named() {
    let lookups = [
        // The system's resolver, as std writes it.
        io::Error::other(
            "failed to lookup address information: nodename nor servname provided, or not known",
        ),
        // Windows sockets, by number.
        io::Error::other("No such host is known. (os error 11001)"),
    ];
    for lookup in lookups {
        let error = crate::pipe::HostLookupFailed::of(lookup);
        assert_eq!(
            from_io(&error, WAIT),
            ProxyFault::NameNotResolved,
            "{error}"
        );
    }
    let error = io::Error::new(io::ErrorKind::NotFound, ResolutionFailed);
    assert_eq!(from_io(&error, WAIT), ProxyFault::NameNotResolved);
}

#[test]
fn a_wait_that_ran_out_is_named_with_its_seconds() {
    let ssh = TunnelError::Connect {
        host: "ssh.example".into(),
        port: 22,
        cause: ConnectCause::HandshakeTimedOut,
    };
    assert_eq!(
        classify(&ssh, Duration::from_millis(7500)),
        ProxyFault::TimedOut { seconds: 8 }
    );
    let timeout = DialError::Timeout {
        stage: crate::pipe::TimedOut::Stage("proxy 7".into()),
    };
    assert_eq!(timeout.fault(WAIT), ProxyFault::TimedOut { seconds: 30 });
}

#[test]
fn seconds_round_up_and_are_never_zero() {
    assert_eq!(seconds(Duration::ZERO), 1);
    assert_eq!(seconds(Duration::from_millis(1)), 1);
    assert_eq!(seconds(Duration::from_secs(30)), 30);
    assert_eq!(seconds(Duration::from_millis(30_001)), 31);
}

#[test]
fn an_authority_brackets_ipv6() {
    assert_eq!(authority("192.0.2.1", 80), "192.0.2.1:80");
    assert_eq!(authority("2001:db8::1", 80), "[2001:db8::1]:80");
    assert_eq!(authority("[2001:db8::1]", 80), "[2001:db8::1]:80");
    assert_eq!(authority("news.example", 563), "news.example:563");
}

#[test]
fn ssh_key_faults_come_from_the_parser_that_refused_them() {
    let fault = |pem: &str| classify(&validate_private_key(pem, None).unwrap_err(), WAIT);
    assert_eq!(
        fault(CLIENT_ED25519_PEM_WITH_PASSPHRASE),
        ProxyFault::SshKeyPassphrase
    );
    assert!(
        matches!(fault(ECDSA_P256_PEM), ProxyFault::SshKeyNotEd25519 { .. }),
        "{}",
        fault(ECDSA_P256_PEM)
    );
    assert!(
        matches!(
            fault(
                "-----BEGIN OPENSSH PRIVATE KEY-----\nbm90IGEga2V5\n-----END OPENSSH PRIVATE KEY-----"
            ),
            ProxyFault::SshKeyUnreadable { .. }
        ),
        "{}",
        fault(
            "-----BEGIN OPENSSH PRIVATE KEY-----\nbm90IGEga2V5\n-----END OPENSSH PRIVATE KEY-----"
        )
    );
}

#[test]
fn an_mldsa_key_is_accepted_where_an_ed25519_key_is() {
    use crate::test_support::{
        CLIENT_ED25519_PEM, CLIENT_MLDSA_PEM, CLIENT_MLDSA_PEM_PASSPHRASE,
        CLIENT_MLDSA_PEM_WITH_PASSPHRASE,
    };
    validate_private_key(CLIENT_ED25519_PEM, None).expect("an Ed25519 key is accepted");
    validate_private_key(&CLIENT_MLDSA_PEM, None).expect("an ML-DSA key is accepted");
    validate_private_key(
        &CLIENT_MLDSA_PEM_WITH_PASSPHRASE,
        Some(CLIENT_MLDSA_PEM_PASSPHRASE),
    )
    .expect("an ML-DSA key with its passphrase is accepted");
    // Without its passphrase it is refused for that, not for its type.
    assert_eq!(
        classify(
            &validate_private_key(&CLIENT_MLDSA_PEM_WITH_PASSPHRASE, None).unwrap_err(),
            WAIT
        ),
        ProxyFault::SshKeyPassphrase
    );
}

#[test]
fn a_key_of_another_algorithm_is_named() {
    let error = TunnelError::Configuration(ConfigFault::SshKeyUnsupported {
        algorithm: Some(proxy_tunnels::SshKeyAlgorithm::Rsa),
    });
    assert_eq!(
        classify(&error, WAIT),
        ProxyFault::SshKeyNotEd25519 {
            algorithm: Some(proxy_tunnels::SshKeyAlgorithm::Rsa)
        }
    );
    assert_eq!(
        classify(
            &TunnelError::Configuration(ConfigFault::SshKeyUnsupported { algorithm: None }),
            WAIT
        ),
        ProxyFault::SshKeyNotEd25519 { algorithm: None }
    );
}

#[tokio::test]
async fn an_ssh_tunnel_without_a_key_says_it_needs_one() {
    let mut spec = spec_for("proxy-nokey", "192.0.2.1", 22);
    spec.private_key_pem.clear();
    let error = SshTunnelProvider::new(spec, Arc::new(NoopTunnelObserver))
        .prepare()
        .await
        .unwrap_err();
    assert_eq!(classify(&error, WAIT), ProxyFault::SshKeyMissing);
}

#[test]
fn ssh_session_failures_are_named() {
    let mismatch = TunnelError::HostKeyMismatch {
        host: "ssh.example".into(),
        port: 22,
        expected: "SHA256:old".into(),
        actual: "SHA256:new".into(),
    };
    assert_eq!(
        classify(&mismatch, WAIT),
        ProxyFault::SshHostKeyChanged {
            expected: "SHA256:old".into(),
            actual: "SHA256:new".into()
        }
    );
    let auth = TunnelError::Auth {
        username: "operator".into(),
        host: "ssh.example".into(),
        port: 22,
        cause: AuthCause::KeyRejected,
    };
    assert_eq!(
        classify(&auth, WAIT),
        ProxyFault::SshKeyRejected {
            username: "operator".into()
        }
    );
    let refused = TunnelError::Dial {
        host: "news.example".into(),
        port: 563,
        cause: DialCause::ChannelRefused(ChannelRefusal::AdministrativelyProhibited),
    };
    assert_eq!(
        classify(&refused, WAIT),
        ProxyFault::SshForwardingRefused {
            target: target("news.example:563")
        }
    );
    let cause = ConnectCause::Session(SessionFault::KeyExchange);
    let other = TunnelError::Connect {
        host: "ssh.example".into(),
        port: 22,
        cause: cause.clone(),
    };
    assert_eq!(
        classify(&other, WAIT),
        ProxyFault::SshHandshakeFailed { cause }
    );
}

#[test]
fn a_tunnel_that_cannot_reach_a_destination_says_why() {
    let dial = |cause: DialCause| TunnelError::Dial {
        host: "news.example".into(),
        port: 563,
        cause,
    };
    assert_eq!(
        classify(&dial(DialCause::Refused), WAIT),
        ProxyFault::DestinationRefused {
            target: target("news.example:563")
        }
    );
    assert_eq!(
        classify(&dial(DialCause::ChannelSilent), WAIT),
        ProxyFault::DestinationTimedOut {
            target: target("news.example:563")
        }
    );
    assert_eq!(
        classify(&dial(DialCause::Name(NameFault::Unknown)), WAIT),
        ProxyFault::NameNotResolved
    );
    assert_eq!(
        classify(
            &dial(DialCause::ChannelRefused(ChannelRefusal::ConnectFailed)),
            WAIT
        ),
        ProxyFault::DestinationUnreachable {
            target: target("news.example:563"),
            reply: Unopened::Tunnel(DialCause::ChannelRefused(ChannelRefusal::ConnectFailed))
        }
    );
}

#[test]
fn wireguard_key_faults_come_from_the_validator_that_refused_them() {
    let private = base64::prelude::BASE64_STANDARD.encode([7u8; 32]);
    let own = public_key_of(&[7u8; 32]);
    let peer = public_key_of(&[9u8; 32]);
    let fault = |private: &str, peer: &str| {
        classify(
            &validate_wireguard_keys(private, peer, None).unwrap_err(),
            WAIT,
        )
    };
    assert_eq!(fault("", &peer), ProxyFault::WireGuardKeyInvalid);
    assert_eq!(
        fault(&private, "not base64!"),
        ProxyFault::WireGuardKeyInvalid
    );
    assert_eq!(fault(&private, &own), ProxyFault::WireGuardPeerIsSelf);
    assert_eq!(
        classify(&parse_key("AAAA").unwrap_err(), WAIT),
        ProxyFault::WireGuardKeyInvalid
    );
}

#[test]
fn wireguard_tunnel_failures_are_named() {
    let connect = |cause: WireGuardCause| TunnelError::WireGuardConnect {
        host: "wg.example".into(),
        port: 51820,
        cause,
    };
    let silent = connect(WireGuardCause::NoHandshake {
        seconds: 12,
        public_key: "KEY+/abc=".into(),
    });
    assert_eq!(
        classify(&silent, WAIT),
        ProxyFault::WireGuardNoHandshake {
            seconds: 12,
            public_key: "KEY+/abc=".into()
        }
    );
    assert_eq!(
        classify(&connect(WireGuardCause::EndpointResolveTimedOut), WAIT),
        ProxyFault::NameNotResolved
    );
    // A carrier's failure is read from the carrier's own error.
    let refused = HopFault::Io(io::Error::from(io::ErrorKind::ConnectionRefused)).engine();
    assert_eq!(
        classify(&connect(WireGuardCause::Carrier(Box::new(refused))), WAIT),
        ProxyFault::Beneath(Box::new(ProxyFault::ConnectionRefused))
    );
    assert_eq!(
        classify(&connect(WireGuardCause::StackStopped), WAIT),
        ProxyFault::WireGuardFailed {
            cause: WireGuardCause::StackStopped
        }
    );
    let no_dns = TunnelError::Configuration(ConfigFault::NoDns);
    assert_eq!(classify(&no_dns, WAIT), ProxyFault::WireGuardNoDns);
}

fn wireguard_failed(cause: WireGuardCause) -> TunnelError {
    TunnelError::WireGuardConnect {
        host: "wg.example".into(),
        port: 51820,
        cause,
    }
}

// A peer that went silent is its own fault, shown as it was before it had
// one: the code, the sentence and the detail its translations name.
#[test]
fn a_silent_peer_is_shown_as_a_failed_tunnel() {
    let fault = classify(
        &wireguard_failed(WireGuardCause::PeerSilent { seconds: 12 }),
        WAIT,
    );
    assert_eq!(fault, ProxyFault::WireGuardPeerSilent { seconds: 12 });
    assert_eq!(fault.code().as_str(), "WIREGUARD_FAILED");
    assert_eq!(
        fault.to_string(),
        "The WireGuard tunnel could not start: the peer did not answer a new handshake within 12s; the tunnel stays up and keeps trying"
    );
    assert_eq!(
        fault.params(),
        vec![(
            "detail",
            Param::Text(
                "the peer did not answer a new handshake within 12s; the tunnel stays up and keeps trying"
                    .into()
            )
        )]
    );
}

// A key goes unanswered on the hop whose handshake did, and on none above
// it: what a hop passes up is shown the same and is not its own.
#[test]
fn a_key_goes_unanswered_only_on_the_hop_it_is_of() {
    for cause in [
        WireGuardCause::NoHandshake {
            seconds: 12,
            public_key: "KEY".into(),
        },
        WireGuardCause::PeerSilent { seconds: 12 },
    ] {
        let lower = wireguard_failed(cause);
        let own = classify(&lower, WAIT);
        assert!(own.key_unanswered(), "{own:?}");
        let dial = DialError::Hop {
            proxy: 7,
            source: lower.clone(),
        };
        let passed_up = [
            wireguard_failed(WireGuardCause::Carrier(Box::new(lower.clone()))),
            wireguard_failed(WireGuardCause::Carrier(Box::new(wireguard_failed(
                WireGuardCause::Carrier(Box::new(lower.clone())),
            )))),
            TunnelError::Connect {
                host: "ssh.example".into(),
                port: 22,
                cause: ConnectCause::Beneath(Box::new(lower)),
            },
            HopFault::Dial(Box::new(dial)).engine(),
        ];
        for error in passed_up {
            let upper = classify(&error, WAIT);
            assert_eq!(upper, ProxyFault::Beneath(Box::new(own.clone())));
            assert!(!upper.key_unanswered());
            assert_eq!(upper.code(), own.code());
            assert_eq!(upper.params(), own.params());
            assert_eq!(upper.to_string(), own.to_string());
        }
    }
    for fault in [
        classify(&wireguard_failed(WireGuardCause::EndpointNoAddress), WAIT),
        classify(&wireguard_failed(WireGuardCause::StackStopped), WAIT),
        ProxyFault::ConnectionRefused,
        timed_out(WAIT),
    ] {
        assert!(!fault.key_unanswered(), "{fault:?}");
    }
    let egress = ProxyFault::NoRouteVia { via: "eth1".into() };
    assert!(egress.beneath().is_egress_own());
}

#[test]
fn http3_failures_are_named() {
    let connect = |cause: Http3Cause| TunnelError::Http3Connect {
        host: "h3.example".into(),
        port: 443,
        cause,
    };
    assert_eq!(
        classify(&connect(Http3Cause::EndpointLookupFailed), WAIT),
        ProxyFault::NameNotResolved
    );
    assert_eq!(
        classify(&connect(Http3Cause::Deadline), WAIT),
        ProxyFault::UdpTimedOut { seconds: 30 }
    );
    assert_eq!(
        classify(&connect(Http3Cause::Handshake), WAIT),
        ProxyFault::Http3HandshakeFailed
    );
    assert_eq!(
        classify(&connect(Http3Cause::Response), WAIT),
        ProxyFault::NotAProxy {
            protocol: ProxyProtocol::Http3
        }
    );
    assert_eq!(
        classify(&connect(Http3Cause::NoStream), WAIT),
        ProxyFault::Http3Failed {
            cause: Http3Cause::NoStream
        }
    );
    let tls = TunnelError::Http3Tls {
        host: "h3.example".into(),
        port: 443,
    };
    assert_eq!(classify(&tls, WAIT), ProxyFault::Http3Tls);
    assert_eq!(
        classify(&TunnelError::Http3ProxyStatus { status: 407 }, WAIT),
        ProxyFault::CredentialsRejected
    );
    assert_eq!(
        classify(&TunnelError::Http3ProxyStatus { status: 403 }, WAIT),
        ProxyFault::ConnectRefused { status: 403 }
    );
}

#[test]
fn an_egress_that_cannot_route_names_its_interface() {
    let unreachable = io::Error::from_raw_os_error(libc::ENETUNREACH);
    let error = io::Error::other(crate::pipe::NoRouteVia {
        via: "eth1".into(),
        said: unreachable.to_string(),
    });
    assert_eq!(
        from_io(&error, WAIT),
        ProxyFault::NoRouteVia { via: "eth1".into() }
    );
    let bind = DialError::Bind(io::Error::from_raw_os_error(libc::EADDRNOTAVAIL));
    assert!(matches!(
        bind.fault(WAIT),
        ProxyFault::EgressUnusable { .. }
    ));
}

#[test]
fn a_hop_error_is_read_through_its_source() {
    let error = DialError::Hop {
        proxy: 7,
        source: hop_before("192.0.2.2", 8080, Reply::Socks(5)),
    };
    assert_eq!(
        error.fault(WAIT),
        ProxyFault::DestinationRefused {
            target: target("192.0.2.2:8080")
        }
    );
    let carried = io::Error::other(HopFault::Said(Said::HttpAuthRequired).engine());
    assert_eq!(from_io(&carried, WAIT), ProxyFault::AuthRequired);
}

#[test]
fn anything_else_keeps_its_own_words() {
    let error = crate::error::saying("tunnel provider stopped");
    assert_eq!(
        classify(&error, WAIT),
        ProxyFault::from(OtherCause::refused(HopFault::Above(
            "tunnel provider stopped".into()
        )))
    );
    assert_eq!(
        classify(&error, WAIT).to_string(),
        "tunnel provider stopped"
    );
    let error = io::Error::other("something new");
    assert_eq!(
        from_io(&error, WAIT),
        ProxyFault::from(OtherCause::Io(io::Error::other("something new").into()))
    );
}

#[test]
fn params_carry_the_names_the_sentences_use() {
    let fault = ProxyFault::WireGuardNoHandshake {
        seconds: 12,
        public_key: "KEY".into(),
    };
    assert_eq!(fault.code(), ProxyFaultCode::WireGuardNoHandshake);
    assert_eq!(
        fault.params(),
        vec![
            ("seconds", Param::Number(12)),
            ("publicKey", Param::Text("KEY".into()))
        ]
    );
    assert_eq!(
        ProxyFault::SshKeyNotEd25519 { algorithm: None }.params(),
        Vec::new()
    );
    assert_eq!(
        ProxyFault::SshKeyNotEd25519 {
            algorithm: Some(proxy_tunnels::SshKeyAlgorithm::Rsa)
        }
        .params(),
        vec![("algorithm", Param::Text("ssh-rsa".into()))]
    );
    assert_eq!(
        ProxyFault::SshKeyNotEd25519 {
            algorithm: Some(proxy_tunnels::SshKeyAlgorithm::Other)
        }
        .params(),
        Vec::new()
    );
    assert_eq!(
        ProxyFault::ConnectRefused { status: 405 }.params(),
        vec![("status", Param::Number(405))]
    );
}

#[test]
fn an_i2p_legs_bridge_and_session_are_told_apart() {
    let leg = || "I2P SAM bridge 127.0.0.1:7656".to_string();
    // What the path to the bridge said stays beneath the bridge's word.
    let beneath = HopFault::Io(io::Error::from(io::ErrorKind::ConnectionRefused)).engine();
    let unreachable = HopFault::I2pBridgeUnreachable {
        leg: leg(),
        source: Some(Box::new(beneath)),
    };
    assert_eq!(
        classify(&unreachable.engine(), WAIT),
        ProxyFault::I2pBridgeUnreachable
    );
    let creating = HopFault::I2pSessionCreating { leg: Some(leg()) };
    assert_eq!(
        classify(&creating.engine(), WAIT),
        ProxyFault::I2pSessionCreating
    );
    let failed = HopFault::I2pSessionFailed {
        leg: leg(),
        fault: weaver_i2p_proto::session::Fault::Router(
            weaver_i2p_proto::session::RouterFault::Sam(
                weaver_i2p_proto::session::SamResult::I2pError,
            ),
        ),
    };
    assert_eq!(
        classify(&failed.engine(), WAIT),
        ProxyFault::I2pSessionFailed
    );
    // A session held back after a failure answers as that failure did.
    let held = HopFault::I2pRetryLater {
        leg: leg(),
        last: Some(Box::new(
            HopFault::I2pBridgeUnreachable {
                leg: leg(),
                source: None,
            }
            .engine(),
        )),
        seconds: 4,
    };
    assert_eq!(
        classify(&held.engine(), WAIT),
        ProxyFault::I2pBridgeUnreachable
    );
    for fault in [
        ProxyFault::I2pBridgeUnreachable,
        ProxyFault::I2pSessionCreating,
        ProxyFault::I2pSessionFailed,
    ] {
        assert!(fault.params().is_empty());
        assert!(fault.code().as_str().starts_with("I2P_"));
    }
}
