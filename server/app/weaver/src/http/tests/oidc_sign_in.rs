// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Signing in with a provider over the HTTP routes, against a provider that
// answers in this process.

#[path = "../../../../../crates/weaver-server-oidc/tests/support/mod.rs"]
mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use support::{CLIENT_ID, CLIENT_SECRET, EcKey, Idp, Method, NOW_SECS, Reply, SUBJECT, shifted};
use weaver_json::{Value, json};
use weaver_server_core::auth::oidc_sign_in::{
    CaChange, OidcSignIn, ProviderConnector, ProviderDraft, SystemClock,
};
use weaver_server_core::auth::{OidcProviderQueries, SignInMethod};
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_oidc::{
    OidcError, OidcHttp, OidcRequest, OidcResponse, OsRandom, Secret, TransportError,
};

use super::*;

const HOST: &str = "weaver.example.test";
const ORIGIN: &str = "https://weaver.example.test";
const BASE: &str = "/weaver";

// The mock provider, which can be taken down.
#[derive(Clone)]
struct Mocked {
    http: Arc<support::MockHttp>,
    down: Arc<AtomicBool>,
}

impl ProviderConnector for Mocked {
    fn connect(&self, _: Option<&str>) -> Result<Arc<dyn OidcHttp>, OidcError> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl OidcHttp for Mocked {
    async fn send(&self, request: OidcRequest) -> Result<OidcResponse, TransportError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(TransportError::Unreachable);
        }
        self.http.send(request).await
    }
}

struct Server {
    db: Database,
    idp: Idp,
    key: EcKey,
    down: Arc<AtomicBool>,
    service: OidcSignIn,
    security: RuntimeSecurityConfig,
    app: Router,
}

struct Answer {
    status: StatusCode,
    location: String,
    cookies: Vec<String>,
    body: Value,
}

impl Answer {
    // The `name=value` of a cookie the answer sets, and its attributes.
    fn cookie(&self, name: &str) -> Option<(&str, &str)> {
        self.cookies
            .iter()
            .find(|cookie| cookie.starts_with(&format!("{name}=")))
            .and_then(|cookie| cookie.split_once("; "))
    }
}

impl Server {
    async fn start(edit: impl FnOnce(&mut ProviderDraft)) -> Self {
        let db = Database::open_in_memory().unwrap();
        let idp = Idp::start();
        let key = EcKey::new("k");
        idp.ready(&key);
        let down = Arc::new(AtomicBool::new(false));
        let service = OidcSignIn::new(
            Mocked {
                http: Arc::clone(&idp.http),
                down: Arc::clone(&down),
            },
            SystemClock,
            OsRandom,
        );
        let security = RuntimeSecurityConfig::default();
        security.apply_stored_access_policy_revision(None, None, false);
        let auth_cache = LoginAuthCache::default();
        let password = hash_password(&test_password()).unwrap();
        db.set_auth_credentials("admin", &password).unwrap();
        auth_cache.replace(Some(CachedLoginAuth::new(
            "admin",
            password,
            &jwt::SigningKeys::for_database(&db).unwrap(),
        )));
        let session_token = SessionToken(Arc::new("unused".to_owned()));
        let peer: SocketAddr = "127.0.0.1:49152".parse().unwrap();
        let inner = Router::new()
            .merge(oidc::routes())
            .route("/api/login", post(auth::login_handler))
            .route("/api/logout", post(auth::logout_handler))
            .route("/api/auth/status", get(auth::auth_status_handler))
            .route("/api/auth/csrf", get(auth::csrf_handler))
            .route("/api/auth/signout-all", post(auth::sign_out_all_handler))
            .route("/api/auth/verify", post(auth::verify_password_handler))
            .layer(axum::middleware::from_fn(auth::enforce_browser_csrf))
            .layer(Extension(Some(service.clone())))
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
            .layer(Extension(assets::BaseUrl(Arc::new(BASE.to_owned()))))
            .layer(Extension(session_token))
            .layer(Extension(auth_cache));
        let server = Self {
            app: Router::new()
                .nest(BASE, inner)
                .layer(axum::extract::connect_info::MockConnectInfo(peer)),
            db,
            idp,
            key,
            down,
            service,
            security,
        };
        let mut draft = server.draft();
        edit(&mut draft);
        server
            .service
            .save(
                &server.db,
                draft,
                Some(SignInMethod::Oidc {
                    subject: SUBJECT.into(),
                }),
            )
            .await
            .unwrap();
        server
    }

    fn draft(&self) -> ProviderDraft {
        ProviderDraft {
            display_name: "Home".into(),
            issuer: self.idp.issuer.clone(),
            client_id: CLIENT_ID.into(),
            client_secret: Some(Secret::new(CLIENT_SECRET)),
            extra_scopes: String::new(),
            groups_claim: "groups".into(),
            required_group: None,
            allowed_subject: Some(SUBJECT.into()),
            ca_pem: CaChange::Keep,
            enabled: true,
            password_login_disabled: false,
        }
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: String,
    ) -> Answer {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{BASE}{path}"))
            .header(header::HOST, HOST);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = self
            .app
            .clone()
            .oneshot(request.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        let headers = response.headers();
        let text = |value: &HeaderValue| value.to_str().unwrap().to_owned();
        Answer {
            status: response.status(),
            location: headers.get(header::LOCATION).map(text).unwrap_or_default(),
            cookies: headers
                .get_all(header::SET_COOKIE)
                .iter()
                .map(text)
                .collect(),
            body: {
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                crate::http::json_response::tests::written_as_before(&bytes);
                weaver_json::from_slice(&bytes).unwrap_or(Value::Null)
            },
        }
    }

    async fn get(&self, path: &str, headers: &[(&str, &str)]) -> Answer {
        self.send("GET", path, headers, String::new()).await
    }

    // Starts at `path` from this server's own page.
    async fn begin(&self, path: &str, cookies: &str) -> Answer {
        self.get(
            path,
            &[
                ("referer", &format!("{ORIGIN}{BASE}")),
                ("sec-fetch-site", "same-origin"),
                ("cookie", cookies),
            ],
        )
        .await
    }

    // The provider's way back for the sign-in `begun` started. The browser
    // comes from the provider's site, so it sends no session cookie.
    async fn come_back(&self, begun: &Answer, subject: &str) -> Answer {
        let sent: std::collections::HashMap<String, String> = reqwest::Url::parse(&begun.location)
            .unwrap()
            .query_pairs()
            .into_owned()
            .collect();
        assert_eq!(
            sent["redirect_uri"],
            format!("{ORIGIN}{BASE}/auth/oidc/callback")
        );
        let mut claims = shifted(self.idp.id_claims(&sent["nonce"]), offset());
        claims
            .as_object_mut()
            .unwrap()
            .insert("sub", json!(subject));
        self.idp.once(
            Method::Post,
            "/token",
            Reply::json(
                200,
                json!({
                    "access_token": "access-token-0001", "token_type": "Bearer",
                    "expires_in": 300, "id_token": self.key.sign(&claims),
                }),
            ),
        );
        let (cookie, _) = begun.cookie("weaver_oidc").unwrap();
        self.get(
            &format!("/auth/oidc/callback?code=code-0001&state={}", sent["state"]),
            &[
                ("cookie", cookie),
                ("sec-fetch-site", "cross-site"),
                ("referer", "https://idp.example.test/"),
            ],
        )
        .await
    }

    async fn sign_in(&self) -> String {
        let begun = self.begin("/auth/oidc/start", "").await;
        let back = self.come_back(&begun, SUBJECT).await;
        back.cookie("weaver_session").unwrap().0.to_owned()
    }

    async fn password_login(&self) -> Answer {
        self.send(
            "POST",
            "/api/login",
            &[("origin", ORIGIN), ("content-type", "application/json")],
            json!({"username": "admin", "password": test_password()}).to_string(),
        )
        .await
    }

    async fn authenticated(&self, session: &str) -> bool {
        self.get("/api/auth/status", &[("cookie", session)])
            .await
            .body["authenticated"]
            == json!(true)
    }

    async fn post_as(&self, path: &str, session: &str, origin: &str, csrf: &str) -> StatusCode {
        self.send(
            "POST",
            path,
            &[
                ("cookie", session),
                ("origin", origin),
                ("x-weaver-csrf", csrf),
            ],
            String::new(),
        )
        .await
        .status
    }

    async fn logout_notice(&self, edit: impl FnOnce(&mut Value)) -> Answer {
        let mut claims = shifted(self.idp.logout_claims(), offset());
        edit(&mut claims);
        let token = self.key.sign_with_header(
            &json!({"alg": "ES256", "kid": self.key.kid, "typ": "logout+jwt"}),
            &claims,
        );
        self.send(
            "POST",
            "/auth/oidc/backchannel-logout",
            &[("content-type", "application/x-www-form-urlencoded")],
            format!("logout_token={token}"),
        )
        .await
    }
}

fn offset() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    i64::try_from(now).unwrap() - i64::try_from(NOW_SECS).unwrap()
}

#[tokio::test]
async fn a_provider_session_behaves_as_a_password_session() {
    let _turn = login_turn().await;
    let server = Server::start(|_| {}).await;

    let begun = server
        .begin("/auth/oidc/start?returnTo=/history?page=2", "")
        .await;
    assert_eq!(begun.status, StatusCode::FOUND);
    let (_, attributes) = begun.cookie("weaver_oidc").unwrap();
    assert_eq!(
        attributes,
        "Path=/weaver/auth/oidc; HttpOnly; SameSite=Lax; Max-Age=600; Secure"
    );
    let back = server.come_back(&begun, SUBJECT).await;
    assert_eq!(back.status, StatusCode::FOUND);
    assert_eq!(back.location, "/weaver/history?page=2");
    assert!(back.cookie("weaver_oidc").unwrap().1.contains("Max-Age=0"));

    let password = server.password_login().await;
    let (provider_cookie, provider_attributes) = back.cookie("weaver_session").unwrap();
    let (password_cookie, password_attributes) = password.cookie("weaver_session").unwrap();
    assert_eq!(provider_attributes, password_attributes);

    for session in [provider_cookie, password_cookie] {
        assert!(server.authenticated(session).await);
        let csrf = server
            .get(
                "/api/auth/csrf",
                &[("cookie", session), ("referer", ORIGIN)],
            )
            .await;
        let csrf = csrf.body["csrfToken"].as_str().unwrap().to_owned();
        let logout = "/api/logout";
        assert_eq!(
            server.post_as(logout, session, ORIGIN, "wrong").await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            server
                .post_as(logout, session, "https://weaver.example.test:8443", &csrf)
                .await,
            StatusCode::FORBIDDEN
        );
        assert!(server.authenticated(session).await);
        assert_eq!(
            server.post_as(logout, session, ORIGIN, &csrf).await,
            StatusCode::OK
        );
        assert!(!server.authenticated(session).await);
    }
}

#[tokio::test]
async fn a_refused_sign_in_carries_only_its_reason() {
    let server = Server::start(|_| {}).await;
    let begun = server.begin("/auth/oidc/start", "").await;
    let back = server.come_back(&begun, "someone-else").await;
    assert_eq!(back.status, StatusCode::FOUND);
    assert_eq!(back.location, "/weaver?oidc=SIGN_IN_ACCOUNT_NOT_ALLOWED");
    assert!(back.cookie("weaver_session").is_none());

    // The same callback again finds no sign-in to finish.
    let again = server.come_back(&begun, SUBJECT).await;
    assert_eq!(again.location, "/weaver?oidc=SIGN_IN_EXPIRED");

    let begun = server.begin("/auth/oidc/start", "").await;
    server.down.store(true, Ordering::SeqCst);
    let unreachable = server.come_back(&begun, SUBJECT).await;
    assert_eq!(
        unreachable.location,
        "/weaver?oidc=OAUTH_PROVIDER_UNREACHABLE"
    );
    assert!(unreachable.cookie("weaver_session").is_none());

    let mut draft = server.draft();
    draft.enabled = false;
    server.service.save(&server.db, draft, None).await.unwrap();
    let off = server.begin("/auth/oidc/start", "").await;
    assert_eq!(off.location, "/weaver?oidc=SIGN_IN_NOT_AVAILABLE");
}

#[tokio::test]
async fn a_start_asked_for_by_another_site_is_refused() {
    let server = Server::start(|_| {}).await;
    let refused = server
        .get(
            "/auth/oidc/start",
            &[("referer", "https://elsewhere.example.test/")],
        )
        .await;
    assert_eq!(refused.location, "/weaver?oidc=SIGN_IN_REQUEST_REFUSED");
    assert!(refused.cookies.is_empty());
}

#[tokio::test]
async fn a_return_path_stays_inside_the_app() {
    let server = Server::start(|_| {}).await;
    for asked in [
        "https://elsewhere.example.test/",
        "//elsewhere.example.test/",
        "/\\elsewhere.example.test",
        "/%0d%0aSet-Cookie:x",
        "/auth/oidc/start",
        "queue",
    ] {
        let begun = server
            .begin(&format!("/auth/oidc/start?returnTo={asked}"), "")
            .await;
        let back = server.come_back(&begun, SUBJECT).await;
        assert_eq!(back.location, "/weaver", "{asked}");
    }
}

#[tokio::test]
async fn another_apps_question_survives_the_sign_in() {
    let server = Server::start(|_| {}).await;
    let address = "a".repeat(2000);
    let page = format!(
        "/oauth/authorize?response_type=code&redirect_uri=https%3A%2F%2Fapp.example.test%2F{address}&scope=read"
    );
    let encoded = page
        .replace('%', "%25")
        .replace('&', "%26")
        .replace('=', "%3D")
        .replace('?', "%3F");
    let begun = server
        .begin(&format!("/auth/oidc/start?returnTo={encoded}"), "")
        .await;
    let back = server.come_back(&begun, SUBJECT).await;
    assert_eq!(back.location, format!("{BASE}{page}"));
}

#[tokio::test]
async fn refused_accounts_are_limited_as_wrong_passwords_are() {
    let server = Server::start(|_| {}).await;
    for _ in 0..auth::LOGIN_MAX_FAILURES {
        let begun = server.begin("/auth/oidc/start", "").await;
        server.come_back(&begun, "someone-else").await;
    }
    let limited = server.begin("/auth/oidc/start", "").await;
    assert_eq!(limited.location, "/weaver?oidc=SIGN_IN_RATE_LIMITED");
}

#[tokio::test]
async fn linking_stores_the_account_and_signs_nobody_in() {
    let _turn = login_turn().await;
    let server = Server::start(|_| {}).await;
    let link = "/auth/oidc/start?link=1";
    let signed_out = server.begin(link, "").await;
    assert_eq!(
        signed_out.location,
        "/weaver/settings/security?oidc=SIGN_IN_REAUTH_REQUIRED"
    );

    let login = server.password_login().await;
    let (session, _) = login.cookie("weaver_session").unwrap();
    let from_elsewhere = server
        .get(
            link,
            &[("cookie", session), ("sec-fetch-site", "cross-site")],
        )
        .await;
    assert_eq!(
        from_elsewhere.location,
        "/weaver/settings/security?oidc=SIGN_IN_REQUEST_REFUSED"
    );

    let begun = server.begin(link, session).await;
    let back = server.come_back(&begun, "the-operator").await;
    assert_eq!(back.location, "/weaver/settings/security");
    assert!(back.cookie("weaver_session").is_none());
    let stored = server.db.oidc_provider().unwrap().unwrap();
    assert_eq!(stored.allowed_subject.as_deref(), Some("the-operator"));
}

// The provider's word is not the operator's password: a change that needs a
// recent password check asks a provider session for it, also when the password
// signs nobody in, and is allowed until the check is fifteen minutes old. A
// password sign-in is such a check.
#[tokio::test]
async fn a_provider_session_is_asked_for_the_password_before_a_security_change() {
    let _turn = login_turn().await;
    for provider_only in [false, true] {
        let server = Server::start(|draft| draft.password_login_disabled = provider_only).await;
        let session = server.sign_in().await;
        let refused = async || key_refused(&server.db, &server.security, &session).await;
        assert_eq!(refused().await.as_deref(), Some("REAUTH_REQUIRED"));
        let csrf = server
            .get(
                "/api/auth/csrf",
                &[("cookie", &session), ("referer", ORIGIN)],
            )
            .await;
        let csrf = csrf.body["csrfToken"].as_str().unwrap().to_owned();
        let everywhere = "/api/auth/signout-all";
        assert_eq!(
            server.post_as(everywhere, &session, ORIGIN, &csrf).await,
            StatusCode::PRECONDITION_REQUIRED
        );

        let verify = async |password: String| {
            server
                .send(
                    "POST",
                    "/api/auth/verify",
                    &[
                        ("cookie", &session),
                        ("origin", ORIGIN),
                        ("x-weaver-csrf", &csrf),
                        ("content-type", "application/json"),
                    ],
                    json!({"password": password}).to_string(),
                )
                .await
                .status
        };
        let wrong = verify("wrong-password".to_owned()).await;
        assert_eq!(wrong, StatusCode::UNAUTHORIZED);
        assert_eq!(refused().await.as_deref(), Some("REAUTH_REQUIRED"));
        assert_eq!(verify(test_password()).await, StatusCode::OK);
        assert_eq!(refused().await, None);

        // The same check, fifteen minutes ago.
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let then = i64::try_from(now.as_secs()).unwrap() - 15 * 60;
        let hash = auth::hash_to_hex(session_hash(&session));
        server
            .db
            .verify_browser_session_password(&hash, then)
            .unwrap();
        assert_eq!(refused().await.as_deref(), Some("REAUTH_REQUIRED"));

        if !provider_only {
            let login = server.password_login().await;
            let (password, _) = login.cookie("weaver_session").unwrap();
            let refused = key_refused(&server.db, &server.security, password).await;
            assert_eq!(refused, None);
        }
    }
}

#[tokio::test]
async fn provider_only_sign_in_refuses_the_password_until_a_reset() {
    let _turn = login_turn().await;
    let server = Server::start(|draft| draft.password_login_disabled = true).await;
    let status = server.get("/api/auth/status", &[]).await.body;
    assert_eq!(status["oidc"], json!({"displayName": "Home"}));
    assert_eq!(status["passwordLogin"], json!(false));
    let text = status.to_string();
    for hidden in [CLIENT_ID, CLIENT_SECRET, SUBJECT, "idp.example.test"] {
        assert!(!text.contains(hidden), "{text}");
    }

    let refused = server.password_login().await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert_eq!(refused.body["code"], "PASSWORD_LOGIN_DISABLED");
    assert!(refused.cookies.is_empty());
    let session = server.sign_in().await;
    assert!(server.authenticated(&session).await);

    // A reset, and the same login set up again.
    let login = server.db.get_auth_credentials().unwrap().unwrap();
    server.db.clear_auth_credentials().unwrap();
    server
        .db
        .set_auth_credentials(&login.username, &login.password_hash)
        .unwrap();
    assert_eq!(server.password_login().await.status, StatusCode::OK);
    let status = server.get("/api/auth/status", &[]).await.body;
    assert_eq!(status["passwordLogin"], json!(true));
}

#[tokio::test]
async fn a_logout_notice_needs_no_browser_proof_and_tells_nothing() {
    let _turn = login_turn().await;
    let server = Server::start(|_| {}).await;
    let provider = server.sign_in().await;
    let login = server.password_login().await;
    let (password, _) = login.cookie("weaver_session").unwrap();

    let unknown = server
        .logout_notice(|claims| {
            claims
                .as_object_mut()
                .unwrap()
                .insert("sub", json!("someone-else"));
            claims
                .as_object_mut()
                .unwrap()
                .insert("jti", json!("unknown"));
        })
        .await;
    assert!(server.authenticated(&provider).await);
    let known = server.logout_notice(|_| {}).await;
    assert_eq!((unknown.status, unknown.body), (known.status, known.body));
    assert_eq!(known.status, StatusCode::OK);
    assert!(!server.authenticated(&provider).await);
    assert!(server.authenticated(password).await);

    let repeated = server.logout_notice(|_| {}).await;
    assert_eq!(repeated.status, StatusCode::BAD_REQUEST);
    assert_eq!(repeated.body["code"], "OIDC_LOGOUT_TOKEN_REPEATED");
    let wrong = server
        .logout_notice(|claims| {
            claims
                .as_object_mut()
                .unwrap()
                .insert("aud", json!("another-client"));
        })
        .await;
    assert_eq!(wrong.body["code"], "OIDC_TOKEN_AUDIENCE_MISMATCH");
    let large = server
        .send(
            "POST",
            "/auth/oidc/backchannel-logout",
            &[("content-type", "application/x-www-form-urlencoded")],
            format!("logout_token={}", "a".repeat(16 * 1024)),
        )
        .await;
    assert_eq!(large.status, StatusCode::PAYLOAD_TOO_LARGE);
}
