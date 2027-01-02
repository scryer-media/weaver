// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// PIA against canned answers: no account, token or key here is anyone's.

use super::*;
use crate::vpn_providers::test_http::{MockHttp, Seen, answer};
use aws_lc_rs::encoding::{AsDer as _, PublicKeyX509Der};
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::rsa::KeySize;
use aws_lc_rs::signature::{KeyPair as _, RSA_PKCS1_SHA256, RsaKeyPair};
use jiff::Timestamp;
use std::sync::LazyLock;
use weaver_server_base::clock::ManualClock;
use weaver_server_base::date_text::{Fraction, UtcMark, rfc3339};

const SERVER_KEY: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";
const API_TOKEN: &str = "https://apiv5.privateinternetaccess.com/api/client/v5/api_token";
const REFRESH: &str = "https://apiv5.privateinternetaccess.com/api/client/v5/refresh";
const VPN_TOKEN: &str = "https://apiv5.privateinternetaccess.com/api/client/v5/vpn_token";

// A list, before it is signed.
const LIST: &str = concat!(
    r#"{"groups":{"wg":[{"name":"wireguard","ports":[1337]}]},"regions":["#,
    r#"{"id":"se","name":"SE Stockholm","country":"SE","port_forward":true,"offline":false,"servers":{"wg":["#,
    r#"{"ip":"192.0.2.1","cn":"Server-1-0a"},{"ip":"192.0.2.2","cn":"Server-2-0a"},{"ip":"not an ip","cn":"Server-3-0a"}]}},"#,
    r#"{"id":"uk","name":"UK London","country":"gb","offline":false,"servers":{"wg":[{"ip":"198.51.100.1","cn":"Server-4-0a"}]}},"#,
    r#"{"id":"down","name":"Down","country":"US","offline":true,"servers":{"wg":[{"ip":"203.0.113.1","cn":"Server-5-0a"}]}},"#,
    r#"{"id":"ovpn","name":"No WireGuard","country":"US","offline":false,"servers":{"ovpnudp":[{"ip":"203.0.113.2","cn":"Server-6-0a"}]}},"#,
    r#"{"id":"se","name":"Listed twice","country":"SE","offline":false,"servers":{"wg":[{"ip":"203.0.113.3","cn":"Server-7-0a"}]}}"#,
    "]}",
);

// A real list as PIA served it, with its signature.
const REAL_LIST: &[u8] = include_bytes!("../../tests/fixtures/pia_servers_v6.txt");

// The key the tests' lists are signed with, made for the run.
static TEST_KEY: LazyLock<RsaKeyPair> = LazyLock::new(new_key);

fn new_key() -> RsaKeyPair {
    RsaKeyPair::generate(KeySize::Rsa2048).unwrap()
}

fn key_of(pair: &RsaKeyPair) -> Arc<[u8]> {
    let der: PublicKeyX509Der<'_> = pair.public_key().as_der().unwrap();
    der.as_ref().into()
}

// `list` as PIA sends one: an empty line, then the signature in lines.
fn signed_by(pair: &RsaKeyPair, list: &str) -> String {
    let mut signature = vec![0; pair.public_modulus_len()];
    pair.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        list.as_bytes(),
        &mut signature,
    )
    .unwrap();
    let signature = STANDARD.encode(signature);
    let (first, rest) = signature.split_at(60);
    format!("{list}\n\n{first}\n{rest}\n")
}

fn signed(list: &str) -> String {
    signed_by(&TEST_KEY, list)
}

// Where each test's clock starts.
const START_MS: i64 = 1_790_000_000_000;

fn pia() -> Pia {
    pia_on(Arc::new(ManualClock::at_unix_ms(START_MS)))
}

fn pia_on(clock: Arc<ManualClock>) -> Pia {
    Pia {
        clock,
        regions_key: key_of(&TEST_KEY),
        ..Pia::default()
    }
}

// The date `days` after the clock's start.
fn in_days(days: i64) -> String {
    let at = Timestamp::from_millisecond(START_MS).unwrap() + SignedDuration::from_hours(24 * days);
    rfc3339(at, Fraction::Shortest, UtcMark::Numeric)
}

fn session(api_days: i64, vpn_days: i64) -> SessionBlob {
    Session {
        api: Token {
            token: "api-old".into(),
            expires_at: in_days(api_days),
        },
        vpn: Token {
            token: "vpn_token_old:old".into(),
            expires_at: in_days(vpn_days),
        },
    }
    .blob()
}

fn tokens(blob: &SessionBlob) -> (String, String) {
    let session = Session::from_blob(blob).unwrap();
    (session.api.token, session.vpn.token)
}

fn api_answer(token: &str) -> String {
    format!(
        r#"{{"api_token":"{token}","expires_at":"{}"}}"#,
        in_days(60)
    )
}

fn vpn_answer(name: &str) -> String {
    format!(
        r#"{{"vpn_secret1":"{name}","vpn_secret2":"secret","expires_at":"{}"}}"#,
        in_days(60)
    )
}

fn key_answer(address: &str) -> String {
    format!(
        r#"{{"status":"OK","server_key":"{SERVER_KEY}","server_port":1337,"server_ip":"192.0.2.99",
            "server_vip":"10.1.0.1","peer_ip":"{address}","dns_servers":["10.0.0.243","10.0.0.242"]}}"#
    )
}

fn credentials(username: &str, password: &str) -> SignInRequest {
    SignInRequest {
        username: username.into(),
        password: password.into(),
        ..SignInRequest::default()
    }
}

fn wanted(endpoint: &str, current_host: Option<&str>) -> TunnelRequest {
    TunnelRequest {
        endpoint: endpoint.into(),
        current_host: current_host.map(Into::into),
    }
}

// A key request's parts: the server dialled, the name its certificate must
// carry, the token and the public key.
fn key_request(seen: &Seen) -> (String, String, String, String) {
    let url = reqwest::Url::parse(&seen.url).unwrap();
    assert_eq!((url.port(), url.path()), (Some(1337), "/addKey"));
    let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
    let pin = seen.certificate.clone().expect("a pinned certificate");
    assert_eq!(pin.authority, AUTHORITY);
    (
        url.host_str().unwrap().to_owned(),
        pin.name,
        query["pt"].clone(),
        query["pubkey"].clone(),
    )
}

#[tokio::test]
async fn regions_with_a_wireguard_server_up_become_rows() {
    let http = MockHttp::default().on(REGIONS_URL, |_| answer(200, signed(LIST)));
    let rows = pia().fetch_servers(&http, None).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (
                row.endpoint(),
                row.display_name(),
                row.country_code.as_str(),
                row.country.as_str()
            ))
            .collect::<Vec<_>>(),
        [
            ("se".to_owned(), "SE Stockholm", "SE", "Sweden"),
            ("uk".to_owned(), "UK London", "GB", "United Kingdom"),
        ]
    );
    // PIA forwards ports in a way Weaver does not speak.
    assert!(rows.iter().all(|row| !row.port_forward));
}

// A list PIA signed is read with the key Weaver ships.
#[tokio::test]
async fn a_list_pia_signed_is_read() {
    let http = MockHttp::default().on(REGIONS_URL, |_| answer(200, REAL_LIST));
    let rows = Pia::default().fetch_servers(&http, None).await.unwrap();
    assert_eq!(rows.len(), 215);
    let sweden = rows.iter().find(|row| row.endpoint() == "sweden").unwrap();
    assert_eq!(sweden.display_name(), "SE Stockholm");
}

// A list that is not as PIA signed it is refused, and none of it is kept.
#[tokio::test]
async fn a_list_without_pias_signature_is_refused() {
    let end = REAL_LIST.iter().rposition(|byte| *byte == b'}').unwrap() + 1;
    // Still JSON, with another address in it.
    let mut changed = REAL_LIST.to_vec();
    let at = changed.windows(4).position(|four| four == b"158.").unwrap();
    changed[at + 2] = b'9';
    let list = std::str::from_utf8(&REAL_LIST[..end]).unwrap();
    for refused in [
        changed,
        REAL_LIST[..end].to_vec(),
        [&REAL_LIST[..end], b"\n\nnot base64!\n"].concat(),
        [REAL_LIST, [b'\n'; SIGNATURE_LIMIT].as_slice()].concat(),
        signed_by(&TEST_KEY, list).into_bytes(),
        Vec::new(),
    ] {
        let http = MockHttp::default().on(REGIONS_URL, move |_| answer(200, refused.clone()));
        let pia = Pia::default();
        assert_eq!(
            pia.fetch_servers(&http, None).await,
            Err(VpnProviderRefusal::ServerListUnverified)
        );
        assert!(pia.known_regions().is_none());
    }
}

#[test]
fn a_public_key_is_read_from_its_pem() {
    let der = key_of(&TEST_KEY);
    let pem = |label: &str| {
        let text = STANDARD.encode(&der);
        let (first, rest) = text.split_at(64);
        format!("-----BEGIN {label}-----\n{first}\r\n{rest}\n-----END {label}-----\n")
    };
    assert_eq!(public_key_der(&pem("PUBLIC KEY")).as_deref(), Some(&*der));
    assert_eq!(public_key_der(&pem("CERTIFICATE")), None);
    assert_eq!(public_key_der(""), None);
    assert!(public_key_der(REGIONS_KEY).is_some());
}

#[tokio::test]
async fn a_sign_in_keeps_tokens_and_not_the_password() {
    let http = MockHttp::default()
        .on(API_TOKEN, |_| answer(200, api_answer("api-new")))
        .on(VPN_TOKEN, |_| answer(200, vpn_answer("new")));
    let outcome = pia()
        .sign_in(&http, credentials(" p0000000 ", "pass word&"))
        .await
        .unwrap();
    let SignInOutcome::Session(blob) = outcome else {
        panic!("not signed in: {outcome:?}");
    };
    assert_eq!(
        tokens(&blob),
        ("api-new".into(), "vpn_token_new:secret".into())
    );
    assert!(!blob.data.to_string().contains("pass word&"));
    let seen = http.seen();
    assert_eq!(
        seen[0].json(),
        weaver_json::json!({ "username": "p0000000", "password": "pass word&" })
    );
    assert_eq!(seen[1].header("authorization"), Some("Token api-new"));
    assert!(seen[1].post);
}

#[tokio::test]
async fn a_refused_sign_in_says_what_was_refused() {
    let none = MockHttp::default();
    for request in [credentials("", "right"), credentials("p0000000", "")] {
        assert_eq!(
            pia().sign_in(&none, request).await,
            Err(VpnProviderRefusal::CredentialsMissing)
        );
    }
    assert!(none.seen().is_empty());

    let wrong = MockHttp::default().on(API_TOKEN, |_| answer(401, "HTTP Token: Access denied."));
    assert_eq!(
        pia()
            .sign_in(&wrong, credentials("p0000000", "wrong"))
            .await,
        Err(VpnProviderRefusal::SignInRefused)
    );
    let no_plan = MockHttp::default()
        .on(API_TOKEN, |_| answer(200, api_answer("api-new")))
        .on(VPN_TOKEN, |_| answer(401, ""));
    assert_eq!(
        pia()
            .sign_in(&no_plan, credentials("p0000000", "right"))
            .await,
        Err(VpnProviderRefusal::VpnScopeMissing)
    );
}

fn replaced(renewal: Renewal) -> SessionBlob {
    match renewal {
        Renewal::Replaced(session) => session,
        other => panic!("not replaced: {other:?}"),
    }
}

#[tokio::test]
async fn tokens_with_time_left_are_kept_and_others_replaced() {
    let none = MockHttp::default();
    assert_eq!(
        pia().renew_session(&none, &session(60, 60)).await,
        Renewal::Serves
    );
    assert!(none.seen().is_empty());

    let http = MockHttp::default()
        .on(REFRESH, |_| answer(200, api_answer("api-new")))
        .on(VPN_TOKEN, |_| answer(200, vpn_answer("new")));
    let renewed = replaced(pia().renew_session(&http, &session(5, 5)).await);
    assert_eq!(
        tokens(&renewed),
        ("api-new".into(), "vpn_token_new:secret".into())
    );
    let seen = http.seen();
    assert_eq!(seen[0].header("authorization"), Some("Token api-old"));
    assert!(seen.iter().all(|seen| seen.post));
    assert_eq!(seen[1].header("authorization"), Some("Token api-new"));
}

// A session is renewed as its tokens come to run out, by the clock the
// provider is given.
#[tokio::test]
async fn a_session_is_renewed_as_its_tokens_run_out() {
    let clock = Arc::new(ManualClock::at_unix_ms(START_MS));
    let pia = pia_on(clock.clone());
    let session = session(60, 60);
    let silent = MockHttp::default();
    clock.advance(Duration::from_secs(39 * 24 * 60 * 60));
    assert_eq!(pia.renew_session(&silent, &session).await, Renewal::Serves);
    assert!(silent.seen().is_empty());

    // Under three weeks left: PIA is asked, and the tokens still serve.
    clock.advance(Duration::from_secs(1));
    assert_eq!(pia.renew_session(&silent, &session).await, Renewal::Serves);
    assert_eq!(silent.seen().len(), 1);

    // Run out: they serve no more.
    clock.advance(Duration::from_secs(21 * 24 * 60 * 60));
    assert!(matches!(
        pia.renew_session(&silent, &session).await,
        Renewal::Refused { replaced: None, .. }
    ));
}

// The servers read with the list serve registrations for ten minutes, and
// are read again after.
#[tokio::test]
async fn a_list_read_a_while_ago_is_read_again_for_a_registration() {
    let http = MockHttp::default()
        .on(REGIONS_URL, |_| answer(200, signed(LIST)))
        .on("https://198.51.100.1:1337/", |_| {
            answer(200, key_answer("10.4.5.6"))
        });
    let clock = Arc::new(ManualClock::at_unix_ms(START_MS));
    let pia = pia_on(clock.clone());
    pia.fetch_servers(&http, None).await.unwrap();
    for (later, reads) in [
        (REGIONS_TTL - Duration::from_secs(1), 1),
        (Duration::from_secs(1), 2),
    ] {
        clock.advance(later);
        pia.register_tunnels(&http, Some(&session(60, 60)), &[wanted("uk", None)])
            .await
            .unwrap()
            .remove(0)
            .unwrap();
        let read = http
            .seen()
            .iter()
            .filter(|seen| seen.url.starts_with(REGIONS_URL))
            .count();
        assert_eq!(read, reads);
    }
}

#[tokio::test]
async fn a_renewal_that_fails_keeps_what_still_serves() {
    let rejecting = MockHttp::default().on(REFRESH, |_| answer(401, ""));
    let rejected = Renewal::Refused {
        replaced: None,
        refusal: VpnProviderRefusal::SessionRejected,
    };
    assert_eq!(
        pia().renew_session(&rejecting, &session(5, 60)).await,
        rejected
    );
    let other = SessionBlob {
        format: SessionFormat::ProtonVpnV1,
        data: serde_json::json!({}),
    };
    assert_eq!(pia().renew_session(&rejecting, &other).await, rejected);

    // PIA is unreachable: tokens with time left serve, spent ones do not.
    let silent = MockHttp::default();
    assert_eq!(
        pia().renew_session(&silent, &session(5, 5)).await,
        Renewal::Serves
    );
    assert!(matches!(
        pia().renew_session(&silent, &session(-1, -1)).await,
        Renewal::Refused { replaced: None, .. }
    ));

    // The account's token was replaced and the other was not: the new one is
    // kept, since the old may be over.
    let halfway = MockHttp::default()
        .on(REFRESH, |_| answer(200, api_answer("api-new")))
        .on(VPN_TOKEN, |_| answer(503, ""));
    let renewed = replaced(pia().renew_session(&halfway, &session(5, 5)).await);
    assert_eq!(
        tokens(&renewed),
        ("api-new".into(), "vpn_token_old:old".into())
    );

    // So it is when the other has run out and nothing serves now.
    let Renewal::Refused {
        replaced: Some(renewed),
        refusal: _,
    } = pia().renew_session(&halfway, &session(5, -1)).await
    else {
        panic!("the new token, and why nothing serves");
    };
    assert_eq!(
        tokens(&renewed),
        ("api-new".into(), "vpn_token_old:old".into())
    );
}

#[tokio::test]
async fn each_registration_makes_its_own_key_at_a_server_of_its_region() {
    let http = MockHttp::default()
        .on(REGIONS_URL, |_| answer(200, signed(LIST)))
        .on("https://192.0.2.1:1337/", |_| {
            answer(200, key_answer("10.1.2.3"))
        })
        .on("https://198.51.100.1:1337/", |_| {
            answer(200, key_answer("10.4.5.6"))
        });
    let pia = pia();
    pia.fetch_servers(&http, None).await.unwrap();
    let answers = pia
        .register_tunnels(
            &http,
            Some(&session(60, 60)),
            &[
                wanted("uk", None),
                wanted("gone", None),
                wanted("se", None),
                wanted("se", None),
            ],
        )
        .await
        .unwrap();
    assert_eq!(answers[1], Err(VpnProviderRefusal::ServerNotFound));
    let uk = answers[0].clone().unwrap();
    assert_eq!((uk.host.as_str(), uk.port), ("198.51.100.1", 1337));
    assert_eq!(uk.peer_public_key, SERVER_KEY);
    assert_eq!(uk.tunnel_addresses, ["10.4.5.6/32"]);
    assert_eq!(
        uk.dns_servers,
        ["10.0.0.243", "10.0.0.242"].map(|ip| ip.parse::<IpAddr>().unwrap())
    );
    let (first, second) = (answers[2].clone().unwrap(), answers[3].clone().unwrap());
    assert_eq!(first.host, "192.0.2.1");
    assert_ne!(first.private_key, second.private_key);

    // The list read a moment ago served, and each server was sent the public
    // half of the key its tunnel holds, under the name the list gives it.
    let seen = http.seen();
    assert_eq!(
        seen.iter()
            .filter(|seen| seen.url.starts_with(REGIONS_URL))
            .count(),
        1
    );
    let mut sent: Vec<_> = seen[1..].iter().map(key_request).collect();
    let mut expected: Vec<_> = [
        (&uk, "Server-4-0a"),
        (&first, "Server-1-0a"),
        (&second, "Server-1-0a"),
    ]
    .map(|(tunnel, name)| {
        let key = weaver_tunnel::parse_key(&tunnel.private_key).unwrap();
        (
            tunnel.host.clone(),
            name.to_owned(),
            "vpn_token_old:old".to_owned(),
            weaver_tunnel::public_key_of(&key),
        )
    })
    .into();
    sent.sort();
    expected.sort();
    assert_eq!(sent, expected);
}

// With no random bytes no key is made, and no server is asked to take one.
#[tokio::test]
async fn no_key_is_registered_without_random_bytes() {
    let http = MockHttp::default().on(REGIONS_URL, |_| answer(200, signed(LIST)));
    let pia = Pia {
        random: |_| Err(getrandom::Error::UNEXPECTED),
        ..pia()
    };
    pia.fetch_servers(&http, None).await.unwrap();
    let answers = pia
        .register_tunnels(&http, Some(&session(60, 60)), &[wanted("se", None)])
        .await
        .unwrap();
    assert_eq!(answers, [Err(VpnProviderRefusal::RandomUnavailable)]);
    assert_eq!(http.seen().len(), 1);
}

// The stored form, which a later run reads back.
#[test]
fn a_session_is_stored_as_its_two_tokens() {
    let token = |token: &str| Token {
        token: token.into(),
        expires_at: "2027-01-01T00:00:00Z".into(),
    };
    let blob = Session {
        api: token("a"),
        vpn: token("v"),
    }
    .blob();
    assert_eq!(
        blob.data,
        serde_json::json!({
            "api": { "token": "a", "expiresAt": "2027-01-01T00:00:00Z" },
            "vpn": { "token": "v", "expiresAt": "2027-01-01T00:00:00Z" },
        })
    );
    assert_eq!(tokens(&blob), ("a".into(), "v".into()));
}

#[tokio::test]
async fn a_key_goes_to_the_proxys_own_server_first_and_then_to_another() {
    let http = MockHttp::default()
        .on(REGIONS_URL, |_| answer(200, signed(LIST)))
        .on("https://192.0.2.1:1337/", |_| {
            answer(200, key_answer("10.1.2.3"))
        })
        .on("https://192.0.2.2:1337/", |_| {
            answer(200, key_answer("10.1.2.4"))
        });
    let register = async |http: &MockHttp, current: &str| {
        pia()
            .register_tunnels(http, Some(&session(60, 60)), &[wanted("se", Some(current))])
            .await
            .unwrap()
            .remove(0)
            .map(|tunnel| tunnel.host)
    };
    assert_eq!(register(&http, "192.0.2.2").await, Ok("192.0.2.2".into()));
    // The region no longer has the proxy's server.
    assert_eq!(register(&http, "192.0.2.77").await, Ok("192.0.2.1".into()));

    let down = MockHttp::default()
        .on(REGIONS_URL, |_| answer(200, signed(LIST)))
        .on("https://192.0.2.1:1337/", |_| {
            answer(200, key_answer("10.1.2.3"))
        })
        .on("https://192.0.2.2:1337/", |_| {
            answer(200, r#"{"status":"ERROR"}"#)
        });
    assert_eq!(register(&down, "192.0.2.2").await, Ok("192.0.2.1".into()));
    let all_down = MockHttp::default().on(REGIONS_URL, |_| answer(200, signed(LIST)));
    assert_eq!(
        register(&all_down, "192.0.2.2").await,
        Err(VpnProviderRefusal::Unreachable {
            host: "192.0.2.1".into()
        })
    );
}

#[tokio::test]
async fn a_token_the_servers_refuse_needs_signing_in_again() {
    let refusing = MockHttp::default()
        .on(REGIONS_URL, |_| answer(200, signed(LIST)))
        .on("https://192.0.2.", |_| {
            answer(401, r#"{"status":"ERROR","message":"Login failed!"}"#)
        })
        .on("https://198.51.100.1:1337/", |_| {
            answer(200, key_answer("10.4.5.6"))
        });
    let session = session(60, 60);
    assert_eq!(
        pia()
            .register_tunnels(&refusing, Some(&session), &[wanted("se", None)])
            .await,
        Err(VpnProviderRefusal::SessionRejected)
    );
    // Another server took the same token, so it is one server's word.
    let mixed = pia()
        .register_tunnels(
            &refusing,
            Some(&session),
            &[wanted("se", None), wanted("uk", None)],
        )
        .await
        .unwrap();
    assert!(mixed[0].is_err() && mixed[1].is_ok());
    assert_eq!(
        pia()
            .register_tunnels(&refusing, None, &[wanted("se", None)])
            .await,
        Err(VpnProviderRefusal::SessionRejected)
    );
}

#[tokio::test]
async fn an_answer_no_tunnel_can_be_made_from_is_refused() {
    for bad in [
        key_answer("10.1.2.3").replace(SERVER_KEY, "short"),
        key_answer("nowhere"),
        key_answer("10.1.2.3").replace(r#""server_port":1337"#, r#""server_port":0"#),
        "not json".to_owned(),
    ] {
        let http = MockHttp::default()
            .on(REGIONS_URL, |_| answer(200, signed(LIST)))
            .on("https://198.51.100.1:1337/", move |_| {
                answer(200, bad.clone())
            });
        assert_eq!(
            pia()
                .register_tunnels(&http, Some(&session(60, 60)), &[wanted("uk", None)])
                .await
                .unwrap(),
            [Err(VpnProviderRefusal::BadResponse)]
        );
    }
}

// A key request names the token in its URL, which nothing prints.
#[test]
fn a_request_prints_without_its_query() {
    let request = ProviderRequest::get(LABEL, "https://192.0.2.1:1337/addKey?pt=secret", 1);
    let printed = format!("{request:?}");
    assert!(printed.contains("https://192.0.2.1:1337/addKey"));
    assert!(!printed.contains("secret"), "{printed}");
}
