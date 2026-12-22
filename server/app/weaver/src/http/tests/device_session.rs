// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The Android app's own web view as the owner of the server it runs: which
// requests its cookie is judged on, and what a request that has it may do.

use serde_json::{Value, json};
use weaver_server_core::auth::{OauthScope, SignInMethod};
use weaver_server_core::security::{DeviceSession, RuntimeSecurityConfig};
use weaver_server_oidc::OsRandom;

use super::oauth_linking::{Answer, Server, Setting, question, returned};
use super::setup_code::{FirstSetup, first_setup};
use super::*;

const TOKEN: &str = "0707070707070707070707070707070707070707070707070707070707070707";
const HOST: &str = "127.87.86.1:9090";
const ORIGIN: &str = "http://127.87.86.1:9090";
const JSON: (&str, &str) = ("content-type", "application/json");

fn open() -> DeviceSession {
    DeviceSession::Open {
        verifier: auth::hash_to_hex(hash_api_key(TOKEN)),
    }
}

fn security(device_session: DeviceSession, bind: &str) -> RuntimeSecurityConfig {
    let mut security = RuntimeSecurityConfig::default();
    security.http_bind_address = bind.parse().unwrap();
    security.device_session = device_session;
    security.apply_stored_access_policy_revision(None, None, false);
    assert!(security.authenticated_access_mode());
    security
}

fn server(device_session: DeviceSession, bind: &str, peer: &str, login: bool) -> Server {
    Server::with(Setting {
        security: security(device_session, bind),
        login,
        random: Box::new(OsRandom),
        pairing_random: Box::new(OsRandom),
        peer: peer.parse().unwrap(),
        host: HOST,
    })
}

// The app's own server. A connection to its address that names no source of
// its own comes from 127.0.0.1.
fn app(login: bool) -> Server {
    server(open(), "127.87.86.1", "127.0.0.1:49152", login)
}

fn cookie(token: &str) -> String {
    format!("weaver_device={token}")
}

async fn status(server: &Server, headers: &[(&str, &str)]) -> Value {
    let answer = server
        .send("GET", "/api/auth/status", headers, String::new())
        .await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    answer.body
}

async fn csrf(server: &Server) -> Answer {
    server
        .send(
            "GET",
            "/api/auth/csrf",
            &[
                ("cookie", &cookie(TOKEN)),
                ("sec-fetch-site", "same-origin"),
            ],
            String::new(),
        )
        .await
}

// A query with the device cookie, as a page of `origin` sends it.
async fn ask(server: &Server, origin: &str, proof: &str, query: &str) -> Answer {
    server
        .send(
            "POST",
            "/graphql",
            &[
                JSON,
                ("cookie", &cookie(TOKEN)),
                ("origin", origin),
                ("x-weaver-csrf", proof),
            ],
            json!({ "query": query }).to_string(),
        )
        .await
}

async fn is_device(server: &Server, token: &str, extra: &[(&str, &str)]) -> bool {
    let cookie = cookie(token);
    let mut headers = vec![
        ("cookie", cookie.as_str()),
        ("sec-fetch-site", "same-origin"),
    ];
    headers.extend_from_slice(extra);
    let status = status(server, &headers).await;
    assert_eq!(status["authenticated"], status["deviceSession"], "{status}");
    status["deviceSession"] == true
}

#[tokio::test]
async fn the_app_is_the_owner_with_no_login_and_nothing_to_set_up() {
    let server = app(false);
    let status = status(
        &server,
        &[
            ("cookie", &cookie(TOKEN)),
            ("sec-fetch-site", "same-origin"),
        ],
    )
    .await;
    assert_eq!(status["deviceSession"], true, "{status}");
    assert_eq!(status["authenticated"], true, "{status}");
    assert_eq!(status["enabled"], false, "{status}");
    assert_eq!(status["setupRequired"], false, "{status}");

    let proof = csrf(&server).await.text("csrfToken");
    let asked = ask(&server, ORIGIN, &proof, "{ callerScope }").await;
    assert_eq!(asked.body["data"]["callerScope"], "ADMIN", "{}", asked.body);
}

#[tokio::test]
async fn the_cookie_counts_only_over_a_loopback_socket_with_the_whole_token() {
    assert!(is_device(&app(false), TOKEN, &[]).await);
    let same = server(open(), "127.87.86.1", "127.87.86.1:49152", false);
    assert!(is_device(&same, TOKEN, &[]).await);
    // What the server listens on is no part of it: the app's own connection
    // still comes from this device.
    for bind in ["0.0.0.0", "192.0.2.1"] {
        let wide = server(open(), bind, "127.0.0.1:49152", false);
        assert!(is_device(&wide, TOKEN, &[]).await, "{bind}");
    }

    let other = format!("{}8", &TOKEN[..63]);
    for wrong in ["", &TOKEN[..63], other.as_str()] {
        assert!(!is_device(&app(false), wrong, &[]).await, "{wrong}");
    }
    let verifier = auth::hash_to_hex(hash_api_key(TOKEN));
    assert!(!is_device(&app(false), &verifier, &[]).await);

    for (bind, peer) in [
        ("127.87.86.1", "192.0.2.7:49152"),
        ("127.87.86.1", "[2001:db8::7]:49152"),
        ("0.0.0.0", "192.0.2.7:49152"),
        ("0.0.0.0", "[2001:db8::7]:49152"),
        ("192.0.2.1", "192.0.2.1:49152"),
    ] {
        let security = security(open(), bind);
        security.apply_stored_other_devices(Some("true"));
        let server = Server::with(Setting {
            security,
            login: false,
            random: Box::new(OsRandom),
            pairing_random: Box::new(OsRandom),
            peer: peer.parse().unwrap(),
            host: HOST,
        });
        assert!(!is_device(&server, TOKEN, &[]).await, "{bind} {peer}");
    }
    for state in [DeviceSession::Off, DeviceSession::Unavailable] {
        let server = server(state, "127.87.86.1", "127.0.0.1:49152", false);
        assert!(!is_device(&server, TOKEN, &[]).await);
    }
}

#[tokio::test]
async fn a_forwarded_request_is_never_the_app() {
    for header in [
        ("x-forwarded-for", "127.0.0.1"),
        ("x-real-ip", "127.0.0.1"),
        ("forwarded", "for=127.0.0.1"),
        ("x-forwarded-host", HOST),
        ("x-forwarded-proto", "http"),
    ] {
        assert!(
            !is_device(&app(false), TOKEN, &[header]).await,
            "{header:?}"
        );
    }
}

#[tokio::test]
async fn a_page_of_another_origin_cannot_use_the_cookie() {
    let server = app(false);
    let proof = csrf(&server).await.text("csrfToken");
    for origin in [
        "http://127.0.0.1:9090",
        "http://127.87.86.1:9091",
        "https://elsewhere.example.test",
        "null",
    ] {
        let answer = ask(&server, origin, &proof, "{ callerScope }").await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{origin}");
    }
    let without_proof = ask(&server, ORIGIN, "", "{ callerScope }").await;
    assert_eq!(without_proof.status, StatusCode::FORBIDDEN);
    let with_token = ask(&server, ORIGIN, TOKEN, "{ callerScope }").await;
    assert_eq!(with_token.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn the_app_links_another_app_and_makes_keys_with_no_password() {
    let server = app(false);
    let proof = csrf(&server).await.text("csrfToken");
    let client_id = server.register().await;
    let allowed = server
        .send(
            "POST",
            "/oauth/authorize/decision",
            &[
                JSON,
                ("cookie", &cookie(TOKEN)),
                ("origin", ORIGIN),
                ("x-weaver-csrf", &proof),
            ],
            question(&client_id, OauthScope::Admin.code()).to_string(),
        )
        .await;
    assert_eq!(allowed.status, StatusCode::OK, "{}", allowed.body);
    let code = returned(&allowed.text("redirectUri"), "code").unwrap();
    let tokens = server.exchange(&client_id, &code).await;
    assert_eq!(tokens.status, StatusCode::OK, "{}", tokens.body);

    let make = "mutation { createApiKey(name: \"kept\", scope: ADMIN) { key { id } } }";
    let made = ask(&server, ORIGIN, &proof, make).await;
    assert!(made.body["errors"].is_null(), "{}", made.body);
    // The app it linked still makes none.
    let refused = server.graphql(&tokens.text("access_token"), make).await;
    assert_eq!(
        refused.body["errors"][0]["extensions"]["code"], "FORBIDDEN",
        "{}",
        refused.body
    );
}

#[tokio::test]
async fn an_install_with_a_password_keeps_it_beside_the_app() {
    let _turn = login_turn().await;
    let server = app(true);
    assert!(is_device(&server, TOKEN, &[]).await);
    let stranger = status(&server, &[]).await;
    assert_eq!(stranger["enabled"], true, "{stranger}");
    assert_eq!(stranger["authenticated"], false, "{stranger}");
    let login = server
        .send(
            "POST",
            "/api/login",
            &[JSON, ("origin", ORIGIN)],
            json!({"username": "admin", "password": test_password()}).to_string(),
        )
        .await;
    assert_eq!(login.status, StatusCode::OK, "{}", login.body);
}

#[tokio::test]
async fn the_download_client_apis_never_take_the_cookie() {
    let security = security(open(), "127.87.86.1");
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HOST.parse().unwrap());
    headers.insert(header::ORIGIN, ORIGIN.parse().unwrap());
    headers.insert(header::COOKIE, cookie(TOKEN).parse().unwrap());
    let refused = auth::resolve_caller(
        &Database::open_in_memory().unwrap(),
        &LoginAuthCache::default(),
        &ApiKeyCache::default(),
        "",
        &security,
        auth::BrowserSessionPolicy::Denied,
        &headers,
    )
    .await;
    assert_eq!(refused.err(), Some(StatusCode::UNAUTHORIZED));
}

#[test]
fn only_an_open_device_session_leaves_nothing_to_set_up() {
    assert_eq!(
        first_setup(&security(open(), "127.87.86.1")),
        FirstSetup::NotOffered
    );
    // No token to be the owner with: the app shows the code instead.
    assert_eq!(
        first_setup(&security(DeviceSession::Unavailable, "127.87.86.1")),
        FirstSetup::Code
    );
    assert_eq!(
        first_setup(&security(open(), "0.0.0.0")),
        FirstSetup::NotOffered
    );
    assert_eq!(
        first_setup(&security(DeviceSession::Off, "127.0.0.1")),
        FirstSetup::Open
    );
    assert_eq!(
        first_setup(&security(DeviceSession::Off, "192.0.2.1")),
        FirstSetup::Code
    );
}

#[test]
fn a_device_sign_in_has_its_own_code_and_is_never_read_from_a_stored_session() {
    let code = SignInMethod::Device.as_str();
    assert_eq!(code, "device");
    assert_eq!(SignInMethod::Device.subject(), None);
    assert_eq!(SignInMethod::from_stored(code, None), None);
}

#[tokio::test]
async fn the_token_reaches_no_log_and_no_answer() {
    let logs = nzbget_version_uses_jsonrpc::CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    tracing::info!("capture started");

    let server = app(false);
    tracing::debug!(security = ?security(open(), "127.87.86.1"), "settings");
    let answer = csrf(&server).await;
    let proof = answer.text("csrfToken");
    let mut answers = vec![answer];
    answers.push(ask(&server, ORIGIN, &proof, "{ callerScope }").await);
    answers.push(ask(&server, "null", &proof, "{ callerScope }").await);
    answers.push(ask(&server, ORIGIN, "", "{ callerScope }").await);
    for answer in answers {
        assert!(!answer.body.to_string().contains(TOKEN), "{}", answer.body);
    }
    let captured = logs.text();
    assert!(captured.contains("capture started"));
    assert!(!captured.contains(TOKEN), "{captured}");
}
