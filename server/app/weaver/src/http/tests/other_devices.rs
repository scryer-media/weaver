// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Other devices at the server the Android app runs, read from what each of
// them receives: the switch, the code, the paired device's cookie and what it
// allows.

use std::time::Duration;

use serde_json::{Value, json};
use weaver_server_core::auth::pairing::{PAIRING_CODE_TTL_SECS, PAIRING_PAUSE_SECS};
use weaver_server_core::auth::{
    DevicePlatform, MAX_PAIRED_DEVICES, OauthScope, PairedDeviceQueries, SignInMethod,
};
use weaver_server_core::security::{DeviceSession, RuntimeSecurityConfig, SETTING_OTHER_DEVICES};
use weaver_server_core::settings::queries::SettingsQueries;
use weaver_server_oidc::{OsRandom, RandomSource};

use super::oauth_linking::{Answer, NoRandom, Server, Setting, question, returned};
use super::*;
use crate::desktop_proof::{PROOF_PATH, ProofNonce, ProofSecret};

const TOKEN: &str = "0707070707070707070707070707070707070707070707070707070707070707";
// What another device opens, and what the app opens, on the same listener.
const LAN_HOST: &str = "192.0.2.1:9090";
const LAN_ORIGIN: &str = "http://192.0.2.1:9090";
const JSON: (&str, &str) = ("content-type", "application/json");
const PHONE: &str =
    "Mozilla/5.0 (Linux; Android 16; Pixel 10) AppleWebKit/537.36 Chrome/150 Mobile Safari/537.36";
const START_MS: f64 = 1_800_000_000_000.0;

struct Tv {
    server: Server,
    security: RuntimeSecurityConfig,
}

fn at(peer: &str) -> SocketAddr {
    format!("{peer}:49152").parse().unwrap()
}

fn phone() -> SocketAddr {
    at("192.0.2.7")
}

// The settings of a server the app runs, with other devices allowed or not.
fn app_security(allowed: bool) -> RuntimeSecurityConfig {
    let mut security = RuntimeSecurityConfig::default();
    security.http_bind_address = "127.87.86.1".parse().unwrap();
    security.device_session = DeviceSession::Open {
        verifier: auth::hash_to_hex(hash_api_key(TOKEN)),
    };
    security.apply_stored_access_policy_revision(None, None, false);
    security.apply_stored_other_devices(Some(if allowed { "true" } else { "false" }));
    security.listen_for_other_devices();
    security
}

fn tv_with(allowed: bool, login: bool, pairing_random: Box<dyn RandomSource>) -> Tv {
    let security = app_security(allowed);
    Tv {
        server: Server::with(Setting {
            security: security.clone(),
            login,
            random: Box::new(OsRandom),
            pairing_random,
            peer: at("127.0.0.1"),
            host: LAN_HOST,
        }),
        security,
    }
}

fn tv(allowed: bool) -> Tv {
    tv_with(allowed, false, Box::new(OsRandom))
}

fn code_of(answer: &Answer) -> &str {
    answer.body["errors"][0]["extensions"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("no code in {}", answer.body))
}

impl Tv {
    // A query from `peer` with `cookie`, proven as that browser's own.
    async fn ask(&self, peer: SocketAddr, cookie: &str, query: &str) -> Answer {
        let proof = self.csrf(peer, cookie).await;
        assert_eq!(proof.status, StatusCode::OK, "{}", proof.body);
        self.post(peer, "/graphql", cookie, &proof, json!({ "query": query }))
            .await
    }

    async fn csrf(&self, peer: SocketAddr, cookie: &str) -> Answer {
        self.server
            .send_from(
                peer,
                "GET",
                "/api/auth/csrf",
                &[("cookie", cookie), ("sec-fetch-site", "same-origin")],
                String::new(),
            )
            .await
    }

    async fn post(
        &self,
        peer: SocketAddr,
        path: &str,
        cookie: &str,
        proof: &Answer,
        body: Value,
    ) -> Answer {
        let proof = proof.text("csrfToken");
        self.server
            .send_from(
                peer,
                "POST",
                path,
                &[
                    JSON,
                    ("cookie", cookie),
                    ("origin", LAN_ORIGIN),
                    ("x-weaver-csrf", &proof),
                ],
                body.to_string(),
            )
            .await
    }

    // What the app's own screen asks.
    async fn app(&self, query: &str) -> Answer {
        self.ask(at("127.0.0.1"), &format!("weaver_device={TOKEN}"), query)
            .await
    }

    async fn open_pairing(&self) -> Value {
        let answer = self
            .app("mutation { openPairing { code expiresAt pausedUntil } }")
            .await;
        assert!(answer.body["errors"].is_null(), "{}", answer.body);
        answer.body["data"]["openPairing"].clone()
    }

    async fn code(&self) -> String {
        let pairing = self.open_pairing().await;
        pairing["code"].as_str().expect("a code").to_owned()
    }

    async fn enter(&self, peer: SocketAddr, code: &str) -> Answer {
        self.enter_with(peer, &[("origin", LAN_ORIGIN), ("user-agent", PHONE)], code)
            .await
    }

    async fn enter_with(&self, peer: SocketAddr, headers: &[(&str, &str)], code: &str) -> Answer {
        let mut headers = headers.to_vec();
        headers.push(JSON);
        self.server
            .send_from(
                peer,
                "POST",
                "/api/pair",
                &headers,
                json!({ "code": code }).to_string(),
            )
            .await
    }

    // Pairs a phone; its cookie.
    async fn pair(&self) -> String {
        let code = self.code().await;
        let paired = self.enter(phone(), &code).await;
        assert_eq!(paired.status, StatusCode::OK, "{}", paired.body);
        cookie_of(&paired)
    }

    async fn status(&self, peer: SocketAddr, headers: &[(&str, &str)]) -> Answer {
        self.server
            .send_from(peer, "GET", "/api/auth/status", headers, String::new())
            .await
    }

    async fn is_signed_in(&self, cookie: &str) -> bool {
        let answer = self
            .status(
                phone(),
                &[("cookie", cookie), ("sec-fetch-site", "same-origin")],
            )
            .await;
        answer.status == StatusCode::OK && answer.body["authenticated"] == true
    }

    async fn set_allowed(&self, allowed: bool) {
        let answer = self
            .app(&format!(
                "mutation {{ setOtherDevices(enabled: {allowed}) {{ enabled }} }}"
            ))
            .await;
        assert_eq!(
            answer.body["data"]["setOtherDevices"]["enabled"], allowed,
            "{}",
            answer.body
        );
    }
}

fn set_cookie(answer: &Answer) -> &str {
    answer.headers[header::SET_COOKIE].to_str().unwrap()
}

fn cookie_of(answer: &Answer) -> String {
    set_cookie(answer).split(';').next().unwrap().to_owned()
}

fn assert_refused(answer: &Answer, status: StatusCode, code: &str) {
    assert_eq!(answer.status, status, "{}", answer.body);
    assert_eq!(answer.body["code"], code, "{}", answer.body);
    assert!(answer.headers.get(header::SET_COOKIE).is_none());
}

#[tokio::test]
async fn the_code_on_the_tv_pairs_a_phone_as_an_administrator() {
    let tv = tv(true);
    let pairing = tv.open_pairing().await;
    assert_eq!(
        pairing["expiresAt"],
        START_MS + PAIRING_CODE_TTL_SECS as f64 * 1000.0
    );
    assert_eq!(pairing["pausedUntil"], Value::Null);
    let code = pairing["code"].as_str().unwrap();
    let typed = format!(" {}-{} ", code[..3].to_lowercase(), &code[3..]);
    let paired = tv.enter(phone(), &typed).await;
    assert_eq!(paired.status, StatusCode::OK, "{}", paired.body);

    let set = set_cookie(&paired);
    let (cookie, attributes) = set.split_once("; ").unwrap();
    assert_eq!(
        attributes,
        "Path=/weaver; HttpOnly; SameSite=Strict; Max-Age=34560000"
    );
    let token = cookie.strip_prefix("weaver_paired=").unwrap();
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert!(!paired.body.to_string().contains(token));

    let asked = tv
        .ask(
            phone(),
            cookie,
            "{ callerScope otherDevices { enabled devices { platform pairedAt lastSeenAt } } }",
        )
        .await;
    let data = &asked.body["data"];
    assert_eq!(data["callerScope"], "ADMIN", "{}", asked.body);
    assert_eq!(data["otherDevices"]["enabled"], true);
    let devices = data["otherDevices"]["devices"].as_array().unwrap();
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0]["platform"], "ANDROID_PHONE");
    assert_eq!(devices[0]["pairedAt"], START_MS);

    // One use: the code is gone, and a new one is another.
    assert_refused(
        &tv.enter(at("192.0.2.8"), code).await,
        StatusCode::CONFLICT,
        "PAIRING_CLOSED",
    );
    assert_ne!(tv.code().await, code);
}

#[tokio::test]
async fn only_the_apps_own_screen_holds_pairing_open() {
    let _turn = login_turn().await;
    let tv = tv(true);
    let cookie = tv.pair().await;
    for query in [
        "mutation { openPairing { code } }",
        "mutation { closePairing }",
    ] {
        let refused = tv.ask(phone(), &cookie, query).await;
        assert_eq!(code_of(&refused), "FORBIDDEN", "{query}");
        assert!(refused.body["data"].is_null());
    }

    let code = tv.code().await;
    let closed = tv.app("mutation { closePairing }").await;
    assert_eq!(closed.body["data"]["closePairing"], true, "{}", closed.body);
    assert_refused(
        &tv.enter(phone(), &code).await,
        StatusCode::CONFLICT,
        "PAIRING_CLOSED",
    );
}

#[tokio::test]
async fn an_expired_code_is_renewed_by_asking_again() {
    let tv = tv(true);
    let code = tv.code().await;
    tv.server.pass(PAIRING_CODE_TTL_SECS - 1);
    assert_eq!(tv.code().await, code);
    tv.server.pass(1);
    assert_refused(
        &tv.enter(phone(), &code).await,
        StatusCode::CONFLICT,
        "PAIRING_CLOSED",
    );
    assert_ne!(tv.code().await, code);
}

#[tokio::test]
async fn five_wrong_codes_pause_pairing_for_a_minute() {
    let tv = tv(true);
    let code = tv.code().await;
    // The alphabet has no 0, so this is never the code.
    for last in 1..=5 {
        assert_refused(
            &tv.enter(at(&format!("192.0.2.{last}")), "000000").await,
            StatusCode::UNAUTHORIZED,
            "PAIR_CODE_WRONG",
        );
    }
    tv.server.pass(12);
    let paused = tv.enter(phone(), &code).await;
    assert_refused(&paused, StatusCode::TOO_MANY_REQUESTS, "PAIRING_PAUSED");
    assert_eq!(paused.body["retryAfterSeconds"], 48);
    assert_eq!(paused.headers[header::RETRY_AFTER], "48");
    let shown = tv.open_pairing().await;
    assert_eq!(shown["code"], Value::Null);
    assert_eq!(
        shown["pausedUntil"],
        START_MS + PAIRING_PAUSE_SECS as f64 * 1000.0
    );
    tv.server.pass(48);
    assert_ne!(tv.code().await, code);
}

#[tokio::test]
async fn one_address_that_keeps_guessing_is_refused_across_codes() {
    let tv = tv(true);
    for _ in 0..4 {
        tv.code().await;
        tv.enter(phone(), "000000").await;
    }
    tv.app("mutation { closePairing }").await;
    tv.code().await;
    tv.enter(phone(), "000000").await;
    let code = tv.code().await;
    assert_refused(
        &tv.enter(phone(), &code).await,
        StatusCode::TOO_MANY_REQUESTS,
        "PAIRING_PAUSED",
    );
    let other = tv.enter(at("192.0.2.8"), &code).await;
    assert_eq!(other.status, StatusCode::OK, "{}", other.body);
}

#[tokio::test]
async fn pairing_takes_a_small_request_from_its_own_page_only() {
    let tv = tv(true);
    let code = tv.code().await;
    for headers in [
        vec![],
        vec![("origin", "null")],
        vec![("origin", "http://elsewhere.example.test")],
        vec![("origin", LAN_ORIGIN), ("origin", LAN_ORIGIN)],
    ] {
        assert_refused(
            &tv.enter_with(phone(), &headers, &code).await,
            StatusCode::FORBIDDEN,
            "INVALID_BROWSER_REQUEST",
        );
    }
    let large = tv.enter(phone(), &"A".repeat(2048)).await;
    assert_eq!(large.status, StatusCode::PAYLOAD_TOO_LARGE);
    let paired = tv.enter(phone(), &code).await;
    assert_eq!(paired.status, StatusCode::OK, "none of those was a try");
}

#[tokio::test]
async fn without_random_bytes_there_is_no_code_and_a_typed_refusal() {
    let tv = tv_with(true, false, Box::new(NoRandom));
    let refused = tv.app("mutation { openPairing { code } }").await;
    assert_eq!(code_of(&refused), "RANDOM_UNAVAILABLE");
    assert!(refused.body["data"].is_null());
}

#[tokio::test]
async fn the_most_devices_is_refused_by_its_own_code() {
    let tv = tv(true);
    for index in 0..MAX_PAIRED_DEVICES {
        tv.server
            .db
            .insert_paired_device(&hash_api_key(&index.to_string()), DevicePlatform::Other, 1)
            .unwrap()
            .expect("a place");
    }
    let code = tv.code().await;
    assert_refused(
        &tv.enter(phone(), &code).await,
        StatusCode::CONFLICT,
        "PAIRED_DEVICES_FULL",
    );
}

#[tokio::test]
async fn while_not_allowed_another_device_gets_the_refusal_and_nothing_else() {
    let _turn = login_turn().await;
    let tv = tv_with(false, true, Box::new(OsRandom));
    let device = format!("weaver_device={TOKEN}");
    for (method, path, body) in [
        ("GET", "", String::new()),
        ("GET", "/pair", String::new()),
        ("GET", "/assets/app.js", String::new()),
        ("GET", "/api/auth/status", String::new()),
        ("GET", "/api/auth/csrf", String::new()),
        ("GET", "/i2p/proxy.pac", String::new()),
        ("GET", "/i2p/icon/a.i2p", String::new()),
        ("POST", "/api/pair", json!({"code": "ABCDEF"}).to_string()),
        (
            "POST",
            "/api/login",
            json!({"username": "admin", "password": test_password()}).to_string(),
        ),
        (
            "POST",
            "/graphql",
            json!({"query": "{ callerScope }"}).to_string(),
        ),
        ("POST", "/oauth/revoke", String::new()),
    ] {
        for extra in [
            None,
            Some(("cookie", device.as_str())),
            Some(("authorization", "Bearer not-a-key")),
        ] {
            let mut headers = vec![JSON, ("origin", LAN_ORIGIN)];
            headers.extend(extra);
            let refused = tv
                .server
                .send_from(phone(), method, path, &headers, body.clone())
                .await;
            assert_refused(&refused, StatusCode::FORBIDDEN, "OTHER_DEVICES_OFF");
        }
    }
    // The app's own screen is no other device.
    let page = tv.server.send("GET", "/pair", &[], String::new()).await;
    assert_eq!(page.status, StatusCode::OK);
    let refused = tv.app("mutation { openPairing { code } }").await;
    assert_eq!(code_of(&refused), "OTHER_DEVICES_OFF");
}

// The router the server mounts, under `base_url`, and its request counters.
fn mounted(
    base_url: &str,
    security: RuntimeSecurityConfig,
    dir: &std::path::Path,
    desktop_secret: Option<ProofSecret>,
) -> (Router, HttpMetricsHandle) {
    let db = Database::open_in_memory().unwrap();
    let TestQueue { handle, state } = test_scheduler_handle();
    let config = test_config();
    let rss = weaver_server_api::RssService::new(handle.clone(), config.clone(), db.clone());
    let http_metrics = HttpMetricsHandle::new(base_url.to_owned());
    let nntp_pool = Arc::new(weaver_nntp::NntpPool::new(weaver_nntp::PoolConfig {
        servers: Vec::new(),
        max_idle_age: Duration::from_secs(1),
        health_config: weaver_nntp::HealthConfig::default(),
        reconnect_delay: Duration::ZERO,
        stale_check_age: Duration::from_secs(1),
    }));
    let transfer_policy = Arc::new(
        weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry::new(
            db.clone(),
            &[],
        )
        .unwrap(),
    );
    let router = routes::build_router(ServerRuntime {
        schema: graphql_turbo::Schema::build(
            weaver_server_api::QueryRoot::default(),
            weaver_server_api::MutationRoot::default(),
            weaver_server_api::SubscriptionRoot::default(),
        )
        .finish()
        .unwrap(),
        handle: handle.clone(),
        pipeline_state: state,
        scheduled_resume: weaver_server_api::ScheduledResumeCoordinator::new(
            db.clone(),
            handle.clone(),
        ),
        auth_cache: LoginAuthCache::default(),
        api_key_cache: ApiKeyCache::default(),
        backup: weaver_server_api::BackupService::new(
            handle.clone(),
            config.clone(),
            db.clone(),
            rss.clone(),
            dir.to_owned(),
        ),
        rss,
        watch_folder: weaver_server_core::watch_folder::WatchFolderService::new(
            db.clone(),
            handle.clone(),
            config.clone(),
        ),
        metrics_exporter: PrometheusMetricsExporter::new(
            handle,
            db.clone(),
            nntp_pool,
            transfer_policy,
            config.clone(),
        ),
        db,
        config,
        base_url: base_url.to_owned(),
        security,
        restart: weaver_server_core::runtime::restart::RestartController::new(),
        torrents: None,
        torrent_create: None,
        torrent_availability: weaver_server_core::torrents::TorrentAvailability::UNAVAILABLE,
        // The gate stays closed, so no disk is read.
        disk_space: Arc::new(StorageCapacity::start(
            weaver_server_disk::store::Location::local(dir.join("data")),
            weaver_server_disk::store::Location::local(dir.join("intermediate")),
            weaver_server_disk::store::Location::local(dir.join("complete")),
            weaver_server_core::runtime::StartupDiskGate::closed(),
        )),
        http_metrics: http_metrics.clone(),
        log_buffer: weaver_server_core::runtime::log_buffer::LogRingBuffer::new(1),
        desktop_secret,
    });
    (router, http_metrics)
}

#[tokio::test]
async fn the_oauth_metadata_is_refused_to_other_devices_as_registering_is() {
    let dir = tempfile::tempdir().unwrap();
    for base_url in ["", "/weaver"] {
        let security = app_security(false);
        let (router, http_metrics) = mounted(base_url, security.clone(), dir.path(), None);
        let ask = async |peer: SocketAddr, method: &str, path: String| {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .extension(axum::extract::ConnectInfo(peer))
                .header(header::HOST, LAN_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap();
            Answer::of(router.clone().oneshot(request).await.unwrap()).await
        };
        let metadata = format!("{}{base_url}", oauth::METADATA_PATH);

        let refused = ask(phone(), "GET", metadata.clone()).await;
        assert_refused(&refused, StatusCode::FORBIDDEN, "OTHER_DEVICES_OFF");
        let registering = ask(phone(), "POST", format!("{base_url}/oauth/register")).await;
        assert_eq!(registering.status, refused.status);
        assert_eq!(registering.body, refused.body);
        // A refusal is counted too.
        assert!(
            http_metrics
                .snapshot()
                .requests
                .iter()
                .any(|row| row.route == oauth::METADATA_PATH && row.status == 403)
        );
        // The app's own screen is no other device.
        let own = ask(at("127.0.0.1"), "GET", metadata.clone()).await;
        assert_eq!(own.status, StatusCode::OK, "{}", own.body);

        security.apply_stored_other_devices(Some("true"));
        let answered = ask(phone(), "GET", metadata).await;
        assert_eq!(answered.status, StatusCode::OK, "{}", answered.body);
        assert_eq!(answered.body["issuer"], format!("{LAN_ORIGIN}{base_url}"));
    }
}

// The proof a server started by the desktop app answers with: to a loopback
// peer alone, and not there on a server started any other way.
#[tokio::test]
async fn the_desktop_proof_is_answered_to_the_app_and_to_nobody_else() {
    let dir = tempfile::tempdir().unwrap();
    let secret = ProofSecret::generate().unwrap();
    let nonce = ProofNonce::generate().unwrap();
    let ask = async |router: &Router, peer: SocketAddr, path: &str| {
        let request = Request::get(path)
            .extension(axum::extract::ConnectInfo(peer))
            .header(header::HOST, LAN_HOST)
            .body(Body::empty())
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        (status, body)
    };
    let own = at("127.0.0.1");

    let security = app_security(false);
    let (router, _) = mounted("", security.clone(), dir.path(), Some(secret.clone()));
    let (status, proof) = ask(&router, own, &nonce.question()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(secret.proved_by(&nonce, &proof));
    let (status, _) = ask(&router, own, PROOF_PATH).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // Refused by the gate, and by the route once other devices are allowed.
    for allowed in ["false", "true"] {
        security.apply_stored_other_devices(Some(allowed));
        let (status, body) = ask(&router, phone(), &nonce.question()).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(!secret.proved_by(&nonce, &body));
    }

    let (router, _) = mounted("", app_security(false), dir.path(), None);
    let (status, _) = ask(&router, own, &nonce.question()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn while_not_allowed_a_linked_app_keeps_its_access() {
    let tv = tv(false);
    let client_id = tv.server.register().await;
    let own = at("127.0.0.1");
    let device = format!("weaver_device={TOKEN}");
    let proof = tv.csrf(own, &device).await;
    let allowed = tv
        .post(
            own,
            "/oauth/authorize/decision",
            &device,
            &proof,
            question(&client_id, OauthScope::Admin.code()),
        )
        .await;
    let code = returned(&allowed.text("redirectUri"), "code").unwrap();
    let tokens = tv.server.exchange(&client_id, &code).await;
    let bearer = format!("Bearer {}", tokens.text("access_token"));
    let asked = tv
        .server
        .send_from(
            phone(),
            "POST",
            "/graphql",
            &[JSON, ("authorization", &bearer)],
            json!({"query": "{ callerScope }"}).to_string(),
        )
        .await;
    assert_eq!(asked.body["data"]["callerScope"], "ADMIN", "{}", asked.body);
    // The endpoint a linked app renews its token at answers for itself.
    let renewed = tv
        .server
        .send_from(
            phone(),
            "POST",
            "/oauth/token",
            &[("content-type", "application/x-www-form-urlencoded")],
            format!(
                "grant_type=refresh_token&client_id={client_id}&refresh_token={}",
                tokens.text("refresh_token")
            ),
        )
        .await;
    assert_eq!(renewed.status, StatusCode::OK, "{}", renewed.body);
}

#[tokio::test]
async fn the_switch_is_stored_and_keeps_the_devices_it_refuses() {
    let tv = tv(true);
    let cookie = tv.pair().await;
    assert!(tv.is_signed_in(&cookie).await);
    let shown = tv.code().await;

    tv.set_allowed(false).await;
    assert_eq!(
        tv.server.db.get_setting(SETTING_OTHER_DEVICES).unwrap(),
        Some("false".to_owned())
    );
    assert!(!tv.is_signed_in(&cookie).await);
    let listed = tv.app("{ otherDevices { enabled devices { id } } }").await;
    let listed = &listed.body["data"]["otherDevices"];
    assert_eq!(listed["enabled"], false);
    assert_eq!(listed["devices"].as_array().unwrap().len(), 1);
    // Nor does the cookie count for a request from the device itself.
    let own = tv
        .status(
            at("127.0.0.1"),
            &[("cookie", &cookie), ("sec-fetch-site", "same-origin")],
        )
        .await;
    assert_eq!(own.body["authenticated"], false, "{}", own.body);

    tv.set_allowed(true).await;
    assert!(tv.is_signed_in(&cookie).await);
    // Turning the switch off discarded the code that was on show.
    assert_refused(
        &tv.enter(phone(), &shown).await,
        StatusCode::CONFLICT,
        "PAIRING_CLOSED",
    );
}

#[tokio::test]
async fn only_an_install_the_app_runs_can_allow_other_devices() {
    let security = RuntimeSecurityConfig::default();
    security.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
    let server = Server::with(Setting {
        security: security.clone(),
        login: false,
        random: Box::new(OsRandom),
        pairing_random: Box::new(OsRandom),
        peer: at("127.0.0.1"),
        host: "127.0.0.1:9090",
    });
    let refused = server
        .send(
            "POST",
            "/graphql",
            &[JSON, ("origin", "http://127.0.0.1:9090")],
            json!({"query": "mutation { setOtherDevices(enabled: true) { enabled } }"}).to_string(),
        )
        .await;
    assert_ne!(
        refused.body["data"]["setOtherDevices"]["enabled"], true,
        "{}",
        refused.body
    );
    assert_eq!(server.db.get_setting(SETTING_OTHER_DEVICES).unwrap(), None);
    assert!(!security.other_devices_allowed());
}

#[tokio::test]
async fn removing_a_device_ends_its_access_at_once() {
    let tv = tv(true);
    let cookie = tv.pair().await;
    let listed = tv.app("{ otherDevices { devices { id } } }").await;
    let id = listed.body["data"]["otherDevices"]["devices"][0]["id"]
        .as_i64()
        .unwrap();
    let remove = format!("mutation {{ removePairedDevice(id: {id}) }}");
    let removed = tv.app(&remove).await;
    assert_eq!(
        removed.body["data"]["removePairedDevice"], true,
        "{}",
        removed.body
    );
    assert!(!tv.is_signed_in(&cookie).await);
    let again = tv.app(&remove).await;
    assert_eq!(again.body["data"]["removePairedDevice"], false);
    // The browser still sends the dead cookie: it may pair again.
    let code = tv.code().await;
    let paired = tv
        .enter_with(
            phone(),
            &[("origin", LAN_ORIGIN), ("cookie", &cookie)],
            &code,
        )
        .await;
    assert_eq!(paired.status, StatusCode::OK, "{}", paired.body);
}

#[tokio::test]
async fn a_paired_device_changes_nothing_without_its_own_proof() {
    let tv = tv(true);
    let cookie = tv.pair().await;
    let proof = tv.csrf(phone(), &cookie).await.text("csrfToken");
    let token = cookie.strip_prefix("weaver_paired=").unwrap();
    for (origin, proof) in [
        ("http://elsewhere.example.test", proof.as_str()),
        ("null", proof.as_str()),
        (LAN_ORIGIN, ""),
        (LAN_ORIGIN, token),
    ] {
        let refused = tv
            .server
            .send_from(
                phone(),
                "POST",
                "/graphql",
                &[
                    JSON,
                    ("cookie", &cookie),
                    ("origin", origin),
                    ("x-weaver-csrf", proof),
                ],
                json!({"query": "{ callerScope }"}).to_string(),
            )
            .await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{origin} {proof}");
    }
}

#[tokio::test]
async fn a_paired_device_uses_the_routes_an_administrators_browser_does() {
    let tv = tv(true);
    let cookie = tv.pair().await;
    // Behind the recent-password guard, with no password typed.
    let made = tv
        .ask(
            phone(),
            &cookie,
            "mutation { createApiKey(name: \"kept\", scope: ADMIN) { key { id } } }",
        )
        .await;
    assert!(made.body["errors"].is_null(), "{}", made.body);
    let proof = tv.csrf(phone(), &cookie).await;
    let restarted = tv
        .post(phone(), "/api/system/restart", &cookie, &proof, json!({}))
        .await;
    assert_eq!(restarted.status, StatusCode::ACCEPTED, "{}", restarted.body);
    let signed_out = tv
        .post(phone(), "/api/logout", &cookie, &proof, json!({}))
        .await;
    assert_eq!(signed_out.status, StatusCode::OK, "{}", signed_out.body);
    assert!(!tv.is_signed_in(&cookie).await);
    assert!(tv.server.db.paired_devices().unwrap().is_empty());
}

#[tokio::test]
async fn the_routes_that_share_one_guard_take_a_paired_device_and_the_facades_do_not() {
    let tv = tv(true);
    let cookie = tv.pair().await;
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, LAN_HOST.parse().unwrap());
    headers.insert(header::ORIGIN, LAN_ORIGIN.parse().unwrap());
    headers.insert(header::COOKIE, cookie.parse().unwrap());
    let request_auth = RequestAuthContext {
        db: tv.server.db.clone(),
        auth_cache: LoginAuthCache::default(),
        api_key_cache: ApiKeyCache::default(),
        session_token: SessionToken(Arc::new("process".to_owned())),
        security: Arc::new(tv.security.clone()),
        oauth: Default::default(),
    };
    // Downloads, restart, diagnostics and metrics.
    let resolve = async |policy| {
        auth::resolve_caller(
            &request_auth.db,
            &request_auth.auth_cache,
            &request_auth.api_key_cache,
            "process",
            &request_auth.security,
            policy,
            &headers,
        )
        .await
    };
    let Ok(caller) = resolve(auth::BrowserSessionPolicy::TrustedPeer(Some(phone()))).await else {
        panic!("a paired device");
    };
    assert!(caller.scope.is_admin());
    // Backups.
    assert!(
        auth::require_fresh_admin(&request_auth, Some(phone()), &headers)
            .await
            .is_ok()
    );
    // The download-client APIs.
    let facade = resolve(auth::BrowserSessionPolicy::Denied).await;
    assert_eq!(facade.err(), Some(StatusCode::UNAUTHORIZED));
}

#[tokio::test]
async fn a_browser_with_no_access_is_told_to_pair() {
    let _turn = login_turn().await;
    let allowed = tv_with(true, true, Box::new(OsRandom));
    let status = allowed.status(phone(), &[]).await.body;
    assert_eq!(status["pairing"], true, "{status}");
    assert_eq!(status["enabled"], true, "{status}");
    assert_eq!(status["authenticated"], false, "{status}");
    let cookie = allowed.pair().await;
    let status = allowed
        .status(
            phone(),
            &[("cookie", &cookie), ("sec-fetch-site", "same-origin")],
        )
        .await
        .body;
    assert_eq!(status["pairing"], false, "{status}");
    assert_eq!(status["authenticated"], true, "{status}");
    assert_eq!(status["deviceSession"], false, "{status}");

    // The login still signs a browser in beside pairing.
    let login = allowed
        .server
        .send_from(
            phone(),
            "POST",
            "/api/login",
            &[JSON, ("origin", LAN_ORIGIN)],
            json!({"username": "admin", "password": test_password()}).to_string(),
        )
        .await;
    assert_eq!(login.status, StatusCode::OK, "{}", login.body);

    let off = tv(false).status(at("127.0.0.1"), &[]).await.body;
    assert_eq!(off["pairing"], false, "{off}");
}

#[test]
fn a_paired_sign_in_has_its_own_code_and_is_never_read_from_a_stored_session() {
    let code = SignInMethod::Paired.as_str();
    assert_eq!(code, "paired");
    assert_eq!(SignInMethod::Paired.subject(), None);
    assert_eq!(SignInMethod::from_stored(code, None), None);
}

#[tokio::test]
async fn the_code_and_the_token_reach_no_log() {
    let logs = nzbget_version_uses_jsonrpc::CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let tv = tv(true);
    let code = tv.code().await;
    tv.enter(phone(), "000000").await;
    let paired = tv.enter(phone(), &code).await;
    let cookie = cookie_of(&paired);
    tv.ask(phone(), &cookie, "{ callerScope }").await;
    let captured = logs.text();
    assert!(captured.contains("device paired"), "{captured}");
    let token = cookie.strip_prefix("weaver_paired=").unwrap();
    for secret in [code.as_str(), token] {
        assert!(!captured.contains(secret), "{captured}");
    }
}
