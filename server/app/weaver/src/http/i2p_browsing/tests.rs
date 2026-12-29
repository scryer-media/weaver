// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::super::auth::LOGIN_MAX_FAILURES;
use super::*;
use axum::body::{Body, to_bytes};
use axum::http::Request;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::num::NonZeroU16;
use tower::ServiceExt;
use weaver_server_core::persistence::i2p::{BrowsingBind, BrowsingSettings};
use weaver_server_core::security::DeviceSession;
use weaver_server_core::settings::model::I2pBrowsing;

const USERNAME: &str = "amber-turtle";

// Made here, so that no password is written out.
fn password() -> String {
    ('a'..='x').collect()
}

fn login() -> BrowsingLogin {
    BrowsingLogin {
        username: USERNAME.into(),
        password_hash: hash_api_key(&password()),
    }
}

fn basic(username: &str, password: &str) -> HeaderValue {
    let pair = STANDARD.encode(format!("{username}:{password}"));
    HeaderValue::from_str(&format!("Basic {pair}")).unwrap()
}

fn at(address: &str) -> SocketAddr {
    SocketAddr::new(address.parse().unwrap(), 50_000)
}

#[test]
fn this_host_needs_no_login_and_any_other_needs_the_right_one() {
    let access = BrowsingAccess::new(RuntimeSecurityConfig::default());
    let gate = access.with_login(Some(login()));
    let wrong = basic(USERNAME, "wrong");
    for here in ["127.0.0.1", "127.8.8.8", "::1", "::ffff:127.0.0.1"] {
        assert_eq!(gate.admit(at(here), None), Admission::Granted, "{here}");
        assert_eq!(gate.admit(at(here), Some(&wrong)), Admission::Granted);
    }
    for (n, there) in ["192.0.2.7", "10.0.0.2", "::ffff:192.0.2.8", "2001:db8::1"]
        .into_iter()
        .enumerate()
    {
        let there = at(there);
        assert_eq!(gate.admit(there, None), Admission::LoginNeeded);
        let given = [
            wrong.clone(),
            basic("other", &password()),
            basic(USERNAME, ""),
            HeaderValue::from_static("Bearer token"),
            HeaderValue::from_static("Basic !"),
        ];
        assert_eq!(gate.admit(there, Some(&given[n])), Admission::LoginNeeded);
        let right = basic(USERNAME, &password());
        assert_eq!(gate.admit(there, Some(&right)), Admission::Granted);
    }
    // No login was made: nothing is the right one.
    let gate = access.with_login(None);
    assert_eq!(
        gate.admit(at("192.0.2.7"), Some(&basic("", ""))),
        Admission::LoginNeeded
    );
}

#[test]
fn an_address_with_too_many_wrong_logins_waits_and_no_other_does() {
    let access = BrowsingAccess::new(RuntimeSecurityConfig::default());
    let gate = access.with_login(Some(login()));
    let (right, wrong) = (basic(USERNAME, &password()), basic(USERNAME, "wrong"));
    let (one, other) = (at("192.0.2.7"), at("192.0.2.8"));
    // Asking without one is how a browser starts, and is no failure.
    for _ in 0..=LOGIN_MAX_FAILURES {
        assert_eq!(gate.admit(one, None), Admission::LoginNeeded);
    }
    for _ in 1..LOGIN_MAX_FAILURES {
        assert_eq!(gate.admit(one, Some(&wrong)), Admission::LoginNeeded);
    }
    // A right one starts the count again.
    assert_eq!(gate.admit(one, Some(&right)), Admission::Granted);
    for _ in 0..LOGIN_MAX_FAILURES {
        assert_eq!(gate.admit(one, Some(&wrong)), Admission::LoginNeeded);
    }
    assert_eq!(gate.admit(one, Some(&right)), Admission::TooManyFailures);
    assert_eq!(gate.admit(other, Some(&right)), Admission::Granted);
    // A listener opened again does not forget.
    let again = access.with_login(Some(login()));
    assert_eq!(again.admit(one, Some(&right)), Admission::TooManyFailures);
}

#[test]
fn another_device_is_refused_while_none_is_allowed() {
    let mut security = RuntimeSecurityConfig::default();
    security.http_bind_address = "127.87.86.1".parse().unwrap();
    security.device_session = DeviceSession::Open {
        verifier: super::super::auth::hash_to_hex(hash_api_key("app")),
    };
    security.apply_stored_access_policy_revision(None, None, false);
    security.apply_stored_other_devices(Some("false"));
    security.listen_for_other_devices();
    let gate = BrowsingAccess::new(security.clone()).with_login(Some(login()));
    let right = basic(USERNAME, &password());
    let Admission::OtherDevicesOff(json) = gate.admit(at("192.0.2.7"), Some(&right)) else {
        panic!("another device was not refused")
    };
    let said: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert!(said.to_string().contains("OTHER_DEVICES_OFF"), "{said}");
    assert_eq!(gate.admit(at("127.0.0.1"), None), Admission::Granted);
    security.apply_stored_other_devices(Some("true"));
    assert_eq!(
        gate.admit(at("192.0.2.7"), Some(&right)),
        Admission::Granted
    );
}

async fn pac(db: &Database, host: Option<&str>) -> (StatusCode, HeaderMap, String) {
    let router = axum::Router::new()
        .route("/i2p/proxy.pac", axum::routing::get(proxy_pac_handler))
        .layer(Extension(db.clone()));
    let mut request = Request::get("/i2p/proxy.pac");
    if let Some(host) = host {
        request = request.header(header::HOST, host);
    }
    let answer = router
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (status, headers) = (answer.status(), answer.headers().clone());
    let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
    (status, headers, String::from_utf8(body.into()).unwrap())
}

#[tokio::test]
async fn the_proxy_file_is_there_while_browsing_is_on_and_names_only_the_port() {
    let mut db = Database::open_in_memory().unwrap();
    let store = BrowsingStore::new(db.datastore());
    assert_eq!(pac(&db, Some("weaver.lan")).await.0, StatusCode::NOT_FOUND);
    let settings = BrowsingSettings {
        enabled: true,
        port: NonZeroU16::new(4567).unwrap(),
        bind: BrowsingBind::AllInterfaces,
        login: Some(login()),
    };
    store.save_settings(&settings).await.unwrap();
    for (host, proxy) in [
        ("weaver.lan:9090", "weaver.lan:4567"),
        ("192.0.2.1", "192.0.2.1:4567"),
        ("[2001:db8::1]:9090", "[2001:db8::1]:4567"),
    ] {
        let (status, headers, file) = pac(&db, Some(host)).await;
        assert_eq!(status, StatusCode::OK, "{host}: {file}");
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "application/x-ns-proxy-autoconfig"
        );
        assert_eq!(
            file,
            format!(
                "function FindProxyForURL(url, host) {{\n  if (/\\.i2p\\.?$/i.test(host) || \
                 host === \"weaver-i2p-check.invalid\") {{\n    \
                 return \"PROXY {proxy}\";\n  }}\n  return \"DIRECT\";\n}}\n"
            )
        );
    }
    // Nothing of a host is written that is no host's.
    for host in [None, Some("a\"b"), Some("a;b"), Some("")] {
        assert_eq!(pac(&db, host).await.0, StatusCode::BAD_REQUEST, "{host:?}");
    }
    // Not found in a build without browsing, whatever is stored.
    db.set_i2p_browsing(I2pBrowsing::LeftOut);
    assert_eq!(pac(&db, Some("weaver.lan")).await.0, StatusCode::NOT_FOUND);
    db.set_i2p_browsing(I2pBrowsing::Built);
    store
        .save_settings(&BrowsingSettings {
            enabled: false,
            ..settings
        })
        .await
        .unwrap();
    assert_eq!(pac(&db, Some("weaver.lan")).await.0, StatusCode::NOT_FOUND);
}
