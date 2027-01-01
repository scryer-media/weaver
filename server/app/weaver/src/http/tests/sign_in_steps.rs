// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One-time codes at password sign-in, and signing in with a passkey, over the
// HTTP routes.

use weaver_json::{Value, json};
use weaver_server_core::auth::test_support::{
    CountingRandom, ManualClock, SoftwareAuthenticator, authenticator_code,
};
use weaver_server_core::auth::{OneTimeCodes, Passkeys, SignInMethod};
use weaver_server_core::security::RuntimeSecurityConfig;

use super::*;

const HOST: &str = "weaver.example.test";
const ORIGIN: &str = "https://weaver.example.test";
const NOW: i64 = 1_800_000_000;
const PASSKEY_START: &str = "/api/auth/passkey/start";
const PASSKEY_FINISH: &str = "/api/auth/passkey/finish";

struct Server {
    db: Database,
    clock: ManualClock,
    codes: OneTimeCodes,
    passkeys: Passkeys,
    security: RuntimeSecurityConfig,
    app: Router,
}

struct Answer {
    status: StatusCode,
    session: Option<String>,
    body: Value,
}

impl Answer {
    fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or_default()
    }
}

impl Server {
    fn start() -> Self {
        let db = Database::open_in_memory().unwrap();
        let clock = ManualClock::at(NOW);
        let codes = OneTimeCodes::new(Arc::new(clock.clone()), Arc::new(CountingRandom::default()));
        let passkeys = Passkeys::new(Arc::new(clock.clone()), Arc::new(CountingRandom::default()));
        let security = RuntimeSecurityConfig::default();
        security.apply_stored_access_policy_revision(None, None, false);
        let password = hash_password(&test_password()).unwrap();
        db.set_auth_credentials("admin", &password).unwrap();
        let auth_cache = LoginAuthCache::default();
        auth_cache.replace(Some(CachedLoginAuth::new(
            "admin",
            password,
            &jwt::SigningKeys::for_database(&db).unwrap(),
        )));
        let session_token = SessionToken(Arc::new("unused".to_owned()));
        let peer: SocketAddr = "127.0.0.1:49152".parse().unwrap();
        let app = Router::new()
            .merge(passkey::routes())
            .route("/api/login", post(auth::login_handler))
            .route("/api/auth/status", get(auth::auth_status_handler))
            .layer(axum::middleware::from_fn(auth::enforce_browser_csrf))
            .layer(Extension(codes.clone()))
            .layer(Extension(passkeys.clone()))
            .layer(Extension(RequestAuthContext {
                db: db.clone(),
                auth_cache: auth_cache.clone(),
                api_key_cache: ApiKeyCache::default(),
                session_token: session_token.clone(),
                security: Arc::new(security.clone()),
                oauth: Default::default(),
            }))
            .layer(Extension(db.clone()))
            .layer(Extension(security.clone()))
            .layer(Extension(auth::LoginRateLimiter::default()))
            .layer(Extension(ApiKeyCache::default()))
            .layer(Extension(assets::BaseUrl(Arc::new(String::new()))))
            .layer(Extension(session_token))
            .layer(Extension(auth_cache))
            .layer(Extension(axum::extract::ConnectInfo(peer)));
        Self {
            db,
            clock,
            codes,
            passkeys,
            security,
            app,
        }
    }

    async fn send(&self, request: axum::http::request::Builder, body: String) -> Answer {
        let response = self
            .app
            .clone()
            .oneshot(
                request
                    .header(header::HOST, HOST)
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        Answer {
            status: response.status(),
            session: response
                .headers()
                .get(header::SET_COOKIE)
                .and_then(|cookie| cookie.to_str().unwrap().split_once("; "))
                .map(|(cookie, _)| cookie.to_owned()),
            body: {
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                crate::http::json_response::tests::written_as_before(&bytes);
                weaver_json::from_slice(&bytes).unwrap_or(Value::Null)
            },
        }
    }

    async fn post(&self, path: &str, origin: &str, body: &Value) -> Answer {
        let request = Request::post(path)
            .header(header::ORIGIN, origin)
            .header(header::CONTENT_TYPE, "application/json");
        self.send(request, body.to_string()).await
    }

    async fn login(&self, password: &str, code: Option<&str>) -> Answer {
        let mut body = json!({"username": "admin", "password": password});
        if let Some(code) = code {
            body.as_object_mut().unwrap().insert("code", json!(code));
        }
        self.post("/api/login", ORIGIN, &body).await
    }

    async fn status(&self, headers: &[(&str, &str)]) -> Value {
        let mut request = Request::get("/api/auth/status");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        self.send(request, String::new()).await.body
    }

    async fn signed_in(&self, answer: &Answer) -> bool {
        let session = answer.session.as_deref().expect("a session cookie");
        self.status(&[("cookie", session)]).await["authenticated"] == json!(true)
    }

    // Turns one-time codes on: the secret, and the recovery codes.
    fn turn_codes_on(&self) -> (String, Vec<String>) {
        let secret = self
            .codes
            .start(&self.db)
            .unwrap()
            .secret
            .expose()
            .to_owned();
        let code = authenticator_code(&secret, self.clock.seconds());
        let recovery = self.codes.confirm(&self.db, &code).unwrap();
        // The step that turned them on is spent.
        self.clock.advance(60);
        let recovery = recovery.iter().map(|code| code.expose().to_owned());
        (secret, recovery.collect())
    }

    fn add_passkey(&self, origin: &str) -> SoftwareAuthenticator {
        let mut authenticator = SoftwareAuthenticator::new(origin, b"first");
        let started = self.passkeys.start_registration(&self.db, origin).unwrap();
        let made = authenticator.register(&weaver_json::to_value(&started.options).unwrap());
        self.passkeys
            .finish_registration(
                &self.db,
                origin,
                started.ceremony.expose(),
                &weaver_json::from_value(made).unwrap(),
                "Laptop",
            )
            .unwrap();
        authenticator
    }

    // One whole passkey sign-in from `origin`.
    async fn passkey(&self, origin: &str, authenticator: &mut SoftwareAuthenticator) -> Answer {
        let started = self.post(PASSKEY_START, origin, &json!({})).await;
        assert_eq!(started.status, StatusCode::OK, "{:?}", started.body);
        let credential = authenticator.sign_in(&started.body["options"]);
        self.post(
            PASSKEY_FINISH,
            origin,
            &json!({"ceremony": started.body["ceremony"], "credential": credential}),
        )
        .await
    }
}

#[tokio::test]
async fn a_right_password_is_asked_for_its_code() {
    let _turn = login_turn().await;
    let server = Server::start();
    // One that waits for its first code asks for nothing.
    let pending = server.codes.start(&server.db).unwrap();
    assert_eq!(
        server.login(&test_password(), None).await.status,
        StatusCode::OK
    );
    drop(pending);
    let (secret, recovery) = server.turn_codes_on();

    let asked = server.login(&test_password(), None).await;
    assert_eq!(asked.status, StatusCode::UNAUTHORIZED);
    assert_eq!(asked.code(), "ONE_TIME_CODE_REQUIRED");
    assert!(asked.session.is_none());

    let code = authenticator_code(&secret, server.clock.seconds());
    let opened = server.login(&test_password(), Some(&code)).await;
    assert_eq!(opened.status, StatusCode::OK, "{:?}", opened.body);
    assert!(opened.body["csrfToken"].is_string());
    assert!(server.signed_in(&opened).await);

    let again = server.login(&test_password(), Some(&code)).await;
    assert_eq!(again.status, StatusCode::UNAUTHORIZED);
    assert_eq!(again.code(), "ONE_TIME_CODE_INVALID");
    assert!(again.session.is_none());

    let recovered = server.login(&test_password(), Some(&recovery[0])).await;
    assert_eq!(recovered.status, StatusCode::OK);
    let spent = server.login(&test_password(), Some(&recovery[0])).await;
    assert_eq!(spent.code(), "ONE_TIME_CODE_INVALID");
}

#[tokio::test]
async fn a_wrong_password_never_tells_that_codes_are_on() {
    let _turn = login_turn().await;
    let server = Server::start();
    let off = server.login("wrong-password", Some("000000")).await;
    let status_off = server.status(&[]).await;
    let (secret, _) = server.turn_codes_on();
    let code = authenticator_code(&secret, server.clock.seconds());
    for sent in [None, Some("000000"), Some(code.as_str())] {
        let on = server.login("wrong-password", sent).await;
        assert_eq!((on.status, &on.body), (off.status, &off.body));
    }
    assert_eq!(server.status(&[]).await, status_off);
    // Nor was the code spent.
    let opened = server.login(&test_password(), Some(&code)).await;
    assert_eq!(opened.status, StatusCode::OK);
}

#[tokio::test]
async fn wrong_codes_count_as_wrong_passwords_and_a_missing_one_does_not() {
    let _turn = login_turn().await;
    let server = Server::start();
    let (secret, _) = server.turn_codes_on();
    for _ in 0..=auth::LOGIN_MAX_FAILURES {
        let asked = server.login(&test_password(), None).await;
        assert_eq!(asked.code(), "ONE_TIME_CODE_REQUIRED");
    }
    for attempt in 0..auth::LOGIN_MAX_FAILURES {
        // Asking again in between does not clear what was counted.
        assert_eq!(
            server.login(&test_password(), None).await.code(),
            "ONE_TIME_CODE_REQUIRED"
        );
        let refused = server.login(&test_password(), Some("not-a-code")).await;
        assert_eq!(refused.code(), "ONE_TIME_CODE_INVALID", "attempt {attempt}");
    }
    let code = authenticator_code(&secret, server.clock.seconds());
    let locked = server.login(&test_password(), Some(&code)).await;
    assert_eq!(locked.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(locked.code(), "RATE_LIMITED");
}

#[tokio::test]
async fn resetting_the_login_turns_codes_off_and_keeps_passkeys() {
    let _turn = login_turn().await;
    let server = Server::start();
    server.turn_codes_on();
    let mut authenticator = server.add_passkey(ORIGIN);
    assert_eq!(
        server.login(&test_password(), None).await.code(),
        "ONE_TIME_CODE_REQUIRED"
    );
    let login = server.db.get_auth_credentials().unwrap().unwrap();
    server.db.clear_auth_credentials().unwrap();
    server
        .db
        .set_auth_credentials(&login.username, &login.password_hash)
        .unwrap();
    assert_eq!(
        server.login(&test_password(), None).await.status,
        StatusCode::OK
    );
    let opened = server.passkey(ORIGIN, &mut authenticator).await;
    assert_eq!(opened.status, StatusCode::OK);
}

#[tokio::test]
async fn a_passkey_signs_in_without_a_password_or_a_code() {
    let _turn = login_turn().await;
    let server = Server::start();
    let page = [("referer", "https://weaver.example.test/settings")];
    assert_eq!(server.status(&page).await["passkey"], json!(false));
    let mut authenticator = server.add_passkey(ORIGIN);
    server.turn_codes_on();
    assert_eq!(server.status(&page).await["passkey"], json!(true));
    for elsewhere in [
        [("referer", "https://server.example.test/")],
        [("origin", "http://weaver.example.test")],
        [("referer", "https://192.0.2.7/")],
    ] {
        assert_eq!(server.status(&elsewhere).await["passkey"], json!(false));
    }

    let opened = server.passkey(ORIGIN, &mut authenticator).await;
    assert_eq!(opened.status, StatusCode::OK, "{:?}", opened.body);
    assert_eq!(opened.body["ok"], json!(true));
    assert!(server.signed_in(&opened).await);
    let token = opened
        .session
        .as_deref()
        .unwrap()
        .split_once('=')
        .unwrap()
        .1;
    let stored = server
        .db
        .get_active_browser_session(&crate::http::auth::hash_to_hex(hash_api_key(token)), 0)
        .unwrap()
        .unwrap();
    assert_eq!(stored.sign_in, SignInMethod::Passkey);
    // It counts as a recent password check, as signing in with one does.
    let cookie = opened.session.as_deref().unwrap();
    assert_eq!(
        key_refused(&server.db, &server.security, cookie).await,
        None
    );
}

#[tokio::test]
async fn a_passkey_answer_is_taken_once_from_its_own_page() {
    let _turn = login_turn().await;
    let server = Server::start();
    let mut authenticator = server.add_passkey(ORIGIN);
    let started = server.post(PASSKEY_START, ORIGIN, &json!({})).await;
    let answer = json!({
        "ceremony": started.body["ceremony"],
        "credential": authenticator.sign_in(&started.body["options"]),
    });
    assert_eq!(
        server.post(PASSKEY_FINISH, ORIGIN, &answer).await.status,
        StatusCode::OK
    );
    let replayed = server.post(PASSKEY_FINISH, ORIGIN, &answer).await;
    assert_eq!(replayed.status, StatusCode::BAD_REQUEST);
    assert_eq!(replayed.code(), "PASSKEY_CEREMONY_EXPIRED");
    assert!(replayed.session.is_none());

    authenticator.origin = "https://server.example.test".to_owned();
    let elsewhere = server.passkey(ORIGIN, &mut authenticator).await;
    assert_eq!(elsewhere.status, StatusCode::UNAUTHORIZED);
    assert_eq!(elsewhere.code(), "PASSKEY_REFUSED");
    assert!(elsewhere.session.is_none());

    for origin in ["http://weaver.example.test", "https://192.0.2.7"] {
        let refused = server.post(PASSKEY_START, origin, &json!({})).await;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST);
        assert_eq!(refused.code(), "PASSKEY_ORIGIN_UNSUPPORTED");
    }
    let unnamed = server
        .send(Request::post(PASSKEY_START), String::new())
        .await;
    assert_eq!(unnamed.status, StatusCode::FORBIDDEN);
    assert_eq!(unnamed.code(), "INVALID_BROWSER_REQUEST");
}

#[tokio::test]
async fn failed_passkey_answers_limit_the_client() {
    let _turn = login_turn().await;
    let server = Server::start();
    let mut authenticator = server.add_passkey(ORIGIN);
    authenticator.user_verified = false;
    for attempt in 0..auth::LOGIN_MAX_FAILURES {
        if attempt % 2 == 0 {
            let refused = server.passkey(ORIGIN, &mut authenticator).await;
            assert_eq!(refused.code(), "PASSKEY_REFUSED");
        } else {
            let refused = server
                .post(PASSKEY_FINISH, ORIGIN, &json!({"unreadable": true}))
                .await;
            assert_eq!(refused.status, StatusCode::BAD_REQUEST);
            assert_eq!(refused.code(), "PASSKEY_REQUEST_INVALID");
        }
    }
    for path in [PASSKEY_START, PASSKEY_FINISH] {
        let locked = server.post(path, ORIGIN, &json!({})).await;
        assert_eq!(locked.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(locked.code(), "RATE_LIMITED");
    }
    // The client is limited, as after wrong passwords.
    let login = server.login(&test_password(), None).await;
    assert_eq!(login.status, StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test]
async fn an_install_without_sign_in_has_no_passkey_sign_in() {
    let _turn = login_turn().await;
    let mut server = Server::start();
    let security = RuntimeSecurityConfig::default();
    let auth_cache = LoginAuthCache::default();
    server.app = Router::new()
        .merge(passkey::routes())
        .layer(Extension(server.passkeys.clone()))
        .layer(Extension(auth::LoginRateLimiter::default()))
        .layer(Extension(assets::BaseUrl(Arc::new(String::new()))))
        .layer(Extension(RequestAuthContext {
            db: server.db.clone(),
            auth_cache,
            api_key_cache: ApiKeyCache::default(),
            session_token: SessionToken(Arc::new("unused".to_owned())),
            security: Arc::new(security),
            oauth: Default::default(),
        }))
        .layer(axum::extract::connect_info::MockConnectInfo(
            "127.0.0.1:49152".parse::<SocketAddr>().unwrap(),
        ));
    let refused = server.post(PASSKEY_START, ORIGIN, &json!({})).await;
    assert_eq!(refused.status, StatusCode::NOT_FOUND);
    assert_eq!(refused.code(), "PASSKEY_NOT_AVAILABLE");
}
