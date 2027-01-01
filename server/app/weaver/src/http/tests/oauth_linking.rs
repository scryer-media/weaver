// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Linking an app with OAuth over the HTTP routes: registering, the operator's
// answer, the tokens, and what an access token may do.

use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use weaver_server_core::auth::api_keys::AuthApiKeysQueries;
use weaver_server_core::auth::oauth_server::{
    ACCESS_TOKEN_TTL_SECS, AuthorizationRequest, CODE_TTL_SECS, ClientMetadata, OauthServer,
    REFRESH_TOKEN_TTL_SECS, TokenRequest,
};
use weaver_server_core::auth::oidc_sign_in::Clock;
use weaver_server_core::auth::pairing::PairingService;
use weaver_server_core::auth::{
    ConnectedApp, DEAD_GRANT_BATCH, MAX_UNLINKED_CLIENTS, OauthQueries, OauthScope,
    UNLINKED_CLIENT_TTL_SECS,
};
use weaver_server_core::runtime::restart::{RestartCapability, RestartController};
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_oidc::{OsRandom, RandomSource, RandomUnavailable};

use super::*;

const HOST: &str = "weaver.example.test";
const ORIGIN: &str = "https://weaver.example.test";
const BASE: &str = "/weaver";
const RETURN_TO: &str = "https://app.example.test/linked?from=weaver";
// The example of RFC 7636, appendix B.
const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
const CHALLENGE: &str = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
const PROCESS_SESSION: &str = "process-session";
const START: i64 = 1_800_000_000;

struct SetClock(Arc<AtomicI64>);

impl Clock for SetClock {
    fn now(&self) -> SystemTime {
        let now = u64::try_from(self.0.load(Ordering::SeqCst)).unwrap();
        UNIX_EPOCH + Duration::from_secs(now)
    }
}

pub(super) struct NoRandom;

impl RandomSource for NoRandom {
    fn fill(&self, _: &mut [u8]) -> Result<(), RandomUnavailable> {
        Err(RandomUnavailable)
    }
}

pub(super) struct Server {
    pub(super) db: Database,
    now: Arc<AtomicI64>,
    app: Router,
    host: &'static str,
    peer: SocketAddr,
}

// What a test chooses about the server it runs.
pub(super) struct Setting {
    pub(super) security: RuntimeSecurityConfig,
    pub(super) login: bool,
    pub(super) random: Box<dyn RandomSource>,
    pub(super) pairing_random: Box<dyn RandomSource>,
    pub(super) peer: SocketAddr,
    pub(super) host: &'static str,
}

pub(super) struct Answer {
    pub(super) status: StatusCode,
    pub(super) headers: HeaderMap,
    pub(super) body: Value,
}

impl Answer {
    pub(super) async fn of(response: axum::response::Response) -> Self {
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        crate::http::json_response::tests::written_as_before(&bytes);
        Self {
            status,
            headers,
            body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        }
    }

    fn assert_error(&self, code: &str) {
        assert_eq!(self.status, StatusCode::BAD_REQUEST, "{}", self.body);
        assert_eq!(self.body["error"], code, "{}", self.body);
        assert!(self.body["error_description"].is_string());
    }

    pub(super) fn text(&self, field: &str) -> String {
        self.body[field]
            .as_str()
            .unwrap_or_else(|| panic!("no {field} in {}", self.body))
            .to_owned()
    }
}

// A signed-in browser: its cookie and its proof for changes.
struct Browser {
    cookie: String,
    csrf: String,
}

impl Server {
    // A server with a login, as every new installation has.
    fn start() -> Self {
        Self::build(true, Box::new(OsRandom))
    }

    fn build(login: bool, random: Box<dyn RandomSource>) -> Self {
        let security = RuntimeSecurityConfig::default();
        if login {
            security.apply_stored_access_policy_revision(None, None, false);
        } else {
            security.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
        }
        Self::with(Setting {
            security,
            login,
            random,
            pairing_random: Box::new(OsRandom),
            peer: "127.0.0.1:49152".parse().unwrap(),
            host: HOST,
        })
    }

    pub(super) fn with(setting: Setting) -> Self {
        let Setting {
            security,
            login,
            random,
            pairing_random,
            peer,
            host,
        } = setting;
        let db = Database::open_in_memory().unwrap();
        let now = Arc::new(AtomicI64::new(START));
        let auth_cache = LoginAuthCache::default();
        if login {
            let password = hash_password(&test_password()).unwrap();
            db.set_auth_credentials("admin", &password).unwrap();
            auth_cache.replace(Some(CachedLoginAuth::new(
                "admin",
                password,
                &jwt::SigningKeys::for_database(&db).unwrap(),
            )));
        }
        let oauth_server = OauthServer::with_parts(Box::new(SetClock(Arc::clone(&now))), random);
        let pairing =
            PairingService::with_parts(Box::new(SetClock(Arc::clone(&now))), pairing_random);
        let schema: weaver_server_api::WeaverSchema = graphql_turbo::Schema::build(
            weaver_server_api::QueryRoot::default(),
            weaver_server_api::MutationRoot::default(),
            weaver_server_api::SubscriptionRoot::default(),
        )
        .data(db.clone())
        .data(security.clone())
        .data(auth_cache.clone())
        .data(oauth_server.clone())
        .data(ApiKeyCache::default())
        .data(pairing.clone())
        .finish()
        .unwrap();
        let session_token = SessionToken(Arc::new(PROCESS_SESSION.to_owned()));
        let request_auth = RequestAuthContext {
            db: db.clone(),
            auth_cache: auth_cache.clone(),
            api_key_cache: ApiKeyCache::default(),
            session_token: session_token.clone(),
            security: Arc::new(security.clone()),
            oauth: oauth_server,
        };
        let gate_auth = Arc::new(request_auth.clone());
        let base_url = assets::BaseUrl(Arc::new(BASE.to_owned()));
        let gate_base_url = base_url.clone();
        let other_devices_gate = axum::middleware::from_fn(move |request, next| {
            super::super::pairing::refuse_other_devices(
                Arc::clone(&gate_auth),
                gate_base_url.clone(),
                request,
                next,
            )
        });
        let inner = Router::new()
            .merge(oauth::routes())
            .route("/graphql", post(super::super::graphql::graphql_handler))
            .route("/api/login", post(auth::login_handler))
            .route("/api/logout", post(auth::logout_handler))
            .route("/api/pair", super::super::pairing::pair_route())
            .route(
                "/api/system/restart",
                post(super::super::system::restart_handler),
            )
            .fallback(|| async { "a page" })
            .route("/api/auth/csrf", get(auth::csrf_handler))
            .route("/api/auth/status", get(auth::auth_status_handler))
            .layer(axum::middleware::from_fn(auth::enforce_browser_csrf))
            .layer(other_devices_gate.clone())
            .layer(Extension(RestartController::with_capability_source(
                RestartCapability::supported,
            )))
            .layer(Extension(Some(pairing)))
            .layer(Extension(schema))
            .layer(Extension(request_auth.clone()))
            .layer(Extension(db.clone()))
            .layer(Extension(security))
            .layer(Extension(auth::LoginRateLimiter::default()))
            .layer(Extension(ApiKeyCache::default()))
            .layer(Extension(base_url.clone()))
            .layer(Extension(session_token))
            .layer(Extension(auth_cache));
        Self {
            db,
            now,
            host,
            peer,
            app: Router::new()
                .nest(BASE, inner)
                .merge(oauth::metadata_routes(&base_url, request_auth).layer(other_devices_gate)),
        }
    }

    pub(super) fn pass(&self, seconds: i64) {
        self.now.fetch_add(seconds, Ordering::SeqCst);
    }

    pub(super) async fn send(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: String,
    ) -> Answer {
        self.send_from(self.peer, method, path, headers, body).await
    }

    // `path` from the root of the host, outside the base path.
    async fn send_to(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: String,
    ) -> Answer {
        self.request(self.peer, method, path, headers, body).await
    }

    pub(super) async fn send_from(
        &self,
        peer: SocketAddr,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: String,
    ) -> Answer {
        self.request(peer, method, &format!("{BASE}{path}"), headers, body)
            .await
    }

    async fn request(
        &self,
        peer: SocketAddr,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: String,
    ) -> Answer {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .extension(axum::extract::ConnectInfo(peer))
            .header(header::HOST, self.host);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = self
            .app
            .clone()
            .oneshot(request.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        Answer::of(response).await
    }

    async fn post_json(&self, path: &str, body: &Value) -> Answer {
        self.send(
            "POST",
            path,
            &[("content-type", "application/json")],
            body.to_string(),
        )
        .await
    }

    async fn post_form(&self, path: &str, fields: &[(&str, &str)]) -> Answer {
        let mut url = reqwest::Url::parse("http://localhost/").unwrap();
        url.query_pairs_mut().extend_pairs(fields);
        self.send(
            "POST",
            path,
            &[("content-type", "application/x-www-form-urlencoded")],
            url.query().unwrap_or_default().to_owned(),
        )
        .await
    }

    pub(super) async fn register(&self) -> String {
        let answer = self
            .post_json(
                "/oauth/register",
                &json!({"client_name": "Library", "redirect_uris": [RETURN_TO]}),
            )
            .await;
        assert_eq!(answer.status, StatusCode::CREATED, "{}", answer.body);
        answer.text("client_id")
    }

    async fn sign_in(&self) -> Browser {
        let login = self
            .send(
                "POST",
                "/api/login",
                &[("origin", ORIGIN), ("content-type", "application/json")],
                json!({"username": "admin", "password": test_password()}).to_string(),
            )
            .await;
        let cookie = login
            .headers
            .get_all(header::SET_COOKIE)
            .iter()
            .filter_map(|cookie| cookie.to_str().unwrap().split(';').next())
            .find(|cookie| cookie.starts_with("weaver_session="))
            .expect("a session cookie")
            .to_owned();
        let csrf = self
            .send(
                "GET",
                "/api/auth/csrf",
                &[("cookie", &cookie), ("referer", &format!("{ORIGIN}{BASE}"))],
                String::new(),
            )
            .await
            .text("csrfToken");
        Browser { cookie, csrf }
    }

    async fn decide(&self, browser: &Browser, request: &Value) -> Answer {
        self.send(
            "POST",
            "/oauth/authorize/decision",
            &[
                ("content-type", "application/json"),
                ("cookie", &browser.cookie),
                ("origin", ORIGIN),
                ("x-weaver-csrf", &browser.csrf),
            ],
            request.to_string(),
        )
        .await
    }

    // The code of an approved request.
    async fn code(&self, browser: &Browser, client_id: &str, scope: OauthScope) -> String {
        let answer = self
            .decide(browser, &question(client_id, scope.code()))
            .await;
        assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
        let back = answer.text("redirectUri");
        assert!(back.starts_with(&format!("{RETURN_TO}&code=")), "{back}");
        assert_eq!(returned(&back, "state").as_deref(), Some("a b&c"));
        returned(&back, "code").unwrap()
    }

    pub(super) async fn exchange(&self, client_id: &str, code: &str) -> Answer {
        self.post_form(
            "/oauth/token",
            &[
                ("grant_type", "authorization_code"),
                ("client_id", client_id),
                ("code", code),
                ("redirect_uri", RETURN_TO),
                ("code_verifier", VERIFIER),
            ],
        )
        .await
    }

    async fn refresh(&self, client_id: &str, refresh_token: &str) -> Answer {
        self.post_form(
            "/oauth/token",
            &[
                ("grant_type", "refresh_token"),
                ("client_id", client_id),
                ("refresh_token", refresh_token),
            ],
        )
        .await
    }

    async fn revoke(&self, client_id: &str, token: &str) -> Answer {
        self.post_form(
            "/oauth/revoke",
            &[("client_id", client_id), ("token", token)],
        )
        .await
    }

    // Registers and links an app; its id and its first tokens.
    async fn link(&self, browser: &Browser, scope: OauthScope) -> (String, Answer) {
        let client_id = self.register().await;
        let code = self.code(browser, &client_id, scope).await;
        let tokens = self.exchange(&client_id, &code).await;
        assert_eq!(tokens.status, StatusCode::OK, "{}", tokens.body);
        (client_id, tokens)
    }

    pub(super) async fn graphql(&self, bearer: &str, query: &str) -> Answer {
        self.send(
            "POST",
            "/graphql",
            &[
                ("content-type", "application/json"),
                ("authorization", &format!("Bearer {bearer}")),
            ],
            json!({"query": query}).to_string(),
        )
        .await
    }

    async fn accepts(&self, access_token: &str) -> bool {
        let answer = self.graphql(access_token, "{ callerScope }").await;
        match answer.status {
            StatusCode::OK => true,
            StatusCode::UNAUTHORIZED => false,
            other => panic!("unexpected {other}: {}", answer.body),
        }
    }

    fn connected(&self) -> Vec<ConnectedApp> {
        let now = self.now.load(Ordering::SeqCst);
        self.db.oauth_connected_apps(200, 0, now).unwrap()
    }

    fn links(&self) -> usize {
        self.connected().len()
    }
}

pub(super) fn question(client_id: &str, scope: &str) -> Value {
    json!({
        "approved": true,
        "responseType": "code",
        "clientId": client_id,
        "redirectUri": RETURN_TO,
        "scope": scope,
        "state": "a b&c",
        "codeChallenge": CHALLENGE,
        "codeChallengeMethod": "S256",
    })
}

pub(super) fn returned(address: &str, name: &str) -> Option<String> {
    reqwest::Url::parse(address)
        .unwrap()
        .query_pairs()
        .find(|(field, _)| field == name)
        .map(|(_, value)| value.into_owned())
}

// A linked app with full access, made without the routes: its link and its
// access token.
pub(in crate::http) async fn linked_app(db: &Database) -> (i64, String) {
    let oauth = OauthServer::default();
    let client = oauth
        .register(
            db,
            ClientMetadata {
                client_name: Some("Library".into()),
                redirect_uris: Some(vec![RETURN_TO.into()]),
                ..ClientMetadata::default()
            },
        )
        .await
        .unwrap();
    let back = oauth
        .decide(
            db,
            AuthorizationRequest {
                response_type: Some("code".into()),
                client_id: Some(client.client_id.clone()),
                redirect_uri: Some(RETURN_TO.into()),
                scope: Some("admin".into()),
                state: None,
                code_challenge: Some(CHALLENGE.into()),
                code_challenge_method: Some("S256".into()),
            },
            true,
        )
        .await
        .unwrap();
    let issued = oauth
        .token(
            db,
            TokenRequest {
                grant_type: Some("authorization_code".into()),
                client_id: Some(client.client_id),
                code: returned(&back, "code"),
                redirect_uri: Some(RETURN_TO.into()),
                code_verifier: Some(VERIFIER.into()),
                refresh_token: None,
            },
        )
        .await
        .unwrap_or_else(|refusal| panic!("{refusal}"));
    let link = oauth.connected_apps(db, 1, 0).await.unwrap().remove(0);
    (link.grant_id, issued.access_token.expose().to_owned())
}

#[tokio::test]
async fn the_metadata_is_at_the_well_known_path_and_names_every_endpoint() {
    let server = Server::start();
    let answer = server
        .send_to(
            "GET",
            &format!("/.well-known/oauth-authorization-server{BASE}"),
            &[("referer", &format!("{ORIGIN}{BASE}/settings"))],
            String::new(),
        )
        .await;
    assert_eq!(answer.status, StatusCode::OK);
    let issuer = format!("{ORIGIN}{BASE}");
    assert_eq!(
        answer.body,
        json!({
            "issuer": issuer,
            "authorization_endpoint": format!("{issuer}/oauth/authorize"),
            "token_endpoint": format!("{issuer}/oauth/token"),
            "revocation_endpoint": format!("{issuer}/oauth/revoke"),
            "registration_endpoint": format!("{issuer}/oauth/register"),
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "scopes_supported": ["read", "control", "admin"],
            "token_endpoint_auth_methods_supported": ["none"],
            "revocation_endpoint_auth_methods_supported": ["none"],
            "code_challenge_methods_supported": ["S256"],
        })
    );
}

#[tokio::test]
async fn registering_answers_what_was_accepted_and_no_secret() {
    let server = Server::start();
    let answer = server
        .post_json(
            "/oauth/register",
            &json!({
                "client_name": "Library",
                "redirect_uris": [RETURN_TO, "http://192.0.2.7:8080/linked"],
                "client_uri": "https://app.example.test",
                "software_id": "library-1",
                "token_endpoint_auth_method": "none",
                "grant_types": ["authorization_code"],
                "response_types": ["code"],
                "something_else": {"ignored": true},
            }),
        )
        .await;
    assert_eq!(answer.status, StatusCode::CREATED);
    let client_id = answer.text("client_id");
    assert_eq!(
        answer.body,
        json!({
            "client_id": client_id,
            "client_id_issued_at": START,
            "client_name": "Library",
            "redirect_uris": [RETURN_TO, "http://192.0.2.7:8080/linked"],
            "client_uri": "https://app.example.test",
            "software_id": "library-1",
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
        })
    );
    assert_ne!(client_id, server.register().await);
}

#[tokio::test]
async fn registering_refuses_metadata_outside_its_bounds() {
    let server = Server::start();
    let good = || json!({"client_name": "Library", "redirect_uris": [RETURN_TO]});
    let long_uri = format!("https://app.example.test/{}", "a".repeat(2048));
    for (field, value, code) in [
        ("client_name", Value::Null, "invalid_client_metadata"),
        ("client_name", json!(""), "invalid_client_metadata"),
        ("client_name", json!("a\nb"), "invalid_client_metadata"),
        (
            "client_name",
            json!("é".repeat(101)),
            "invalid_client_metadata",
        ),
        ("client_name", json!(7), "invalid_client_metadata"),
        ("redirect_uris", Value::Null, "invalid_redirect_uri"),
        ("redirect_uris", json!([]), "invalid_redirect_uri"),
        (
            "redirect_uris",
            json!(vec![RETURN_TO; 6]),
            "invalid_redirect_uri",
        ),
        ("redirect_uris", json!([long_uri]), "invalid_redirect_uri"),
        (
            "redirect_uris",
            json!([RETURN_TO, "javascript:alert(1)"]),
            "invalid_redirect_uri",
        ),
        (
            "redirect_uris",
            json!(["app://linked"]),
            "invalid_redirect_uri",
        ),
        ("redirect_uris", json!(["/linked"]), "invalid_redirect_uri"),
        (
            "redirect_uris",
            json!(["https://app.example.test/#"]),
            "invalid_redirect_uri",
        ),
        (
            "redirect_uris",
            json!(["https://user@app.example.test/"]),
            "invalid_redirect_uri",
        ),
        (
            "redirect_uris",
            json!(["https://app.example.test/\t"]),
            "invalid_redirect_uri",
        ),
        (
            "client_uri",
            json!("ftp://app.example.test"),
            "invalid_client_metadata",
        ),
        (
            "software_id",
            json!("a".repeat(101)),
            "invalid_client_metadata",
        ),
        (
            "token_endpoint_auth_method",
            json!("client_secret_basic"),
            "invalid_client_metadata",
        ),
        (
            "grant_types",
            json!(["authorization_code", "password"]),
            "invalid_client_metadata",
        ),
        (
            "response_types",
            json!(["token"]),
            "invalid_client_metadata",
        ),
    ] {
        let mut asked = good();
        asked[field] = value;
        let answer = server.post_json("/oauth/register", &asked).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{asked}");
        assert_eq!(answer.body["error"], code, "{asked}");
    }
    let mut longest = good();
    longest["client_name"] = json!("é".repeat(100));
    assert_eq!(
        server.post_json("/oauth/register", &longest).await.status,
        StatusCode::CREATED
    );
    let mut large = good();
    large["padding"] = json!("a".repeat(16 * 1024));
    let answer = server.post_json("/oauth/register", &large).await;
    assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(answer.body["error"], "invalid_client_metadata");
}

#[tokio::test]
async fn registering_prunes_only_apps_without_a_link() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let known = |id: &str| server.db.oauth_client(id).unwrap().is_some();

    let (linked, _) = server.link(&browser, OauthScope::Read).await;
    let old = server.register().await;
    server.pass(UNLINKED_CLIENT_TTL_SECS);
    let first = server.register().await;
    assert!(known(&old), "a day old is not older than a day");
    server.pass(1);
    let second = server.register().await;
    assert!(!known(&old));
    assert!(known(&linked));

    // `first` and `second` count, so this fills the bound.
    for _ in 2..MAX_UNLINKED_CLIENTS {
        server.pass(1);
        server.register().await;
    }
    assert!(known(&first));
    server.pass(1);
    let newest = server.register().await;
    assert!(!known(&first));
    assert!(known(&second) && known(&newest) && known(&linked));
}

#[tokio::test]
async fn an_access_token_does_what_its_scope_allows() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let forbidden =
        |answer: &Answer| answer.body["errors"][0]["extensions"]["code"] == json!("FORBIDDEN");
    for (scope, name, controls, administers) in [
        (OauthScope::Read, "READ", false, false),
        (OauthScope::Control, "CONTROL", true, false),
        (OauthScope::Admin, "ADMIN", true, true),
    ] {
        let (_, tokens) = server.link(&browser, scope).await;
        assert_eq!(tokens.body["token_type"], "Bearer");
        assert_eq!(tokens.body["expires_in"], ACCESS_TOKEN_TTL_SECS);
        assert_eq!(tokens.body["scope"], scope.code());
        assert_eq!(tokens.headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(tokens.headers[header::PRAGMA], "no-cache");
        let access = tokens.text("access_token");
        assert!(access.starts_with("wvat_") && access.len() == 48);
        let refresh = tokens.text("refresh_token");
        assert!(refresh.starts_with("wvrt_") && refresh.len() == 48);

        let asked = server.graphql(&access, "{ callerScope }").await;
        assert_eq!(asked.body["data"]["callerScope"], name, "{}", asked.body);
        // Nothing runs behind this schema, so what is let through fails later.
        let paused = server
            .graphql(&access, "mutation { pauseJob(id: 1) }")
            .await;
        assert_eq!(forbidden(&paused), !controls, "{}", paused.body);
        // Control is enough to read the categories it files jobs under.
        let categories = server.graphql(&access, "{ categories { id } }").await;
        assert_eq!(forbidden(&categories), !controls, "{}", categories.body);
        let keys = server.graphql(&access, "{ apiKeys { id } }").await;
        assert_eq!(forbidden(&keys), !administers, "{}", keys.body);
        // No linked app makes a credential that would outlive its link.
        let made = server
            .graphql(
                &access,
                "mutation { createApiKey(name: \"kept\", scope: ADMIN) { key { id } } }",
            )
            .await;
        assert!(forbidden(&made), "{}", made.body);
        // A refresh token is no credential for the API.
        assert!(!server.accepts(&refresh).await);
    }
}

#[tokio::test]
async fn only_a_signed_in_browser_answers_for_the_operator() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let (client_id, tokens) = server.link(&browser, OauthScope::Admin).await;
    server
        .db
        .insert_api_key("admin", &hash_api_key("an-admin-key"), CallerScope::Admin)
        .unwrap();
    let access = format!("Bearer {}", tokens.text("access_token"));
    let asked = question(&client_id, "admin").to_string();
    let json_type = ("content-type", "application/json");
    let cookie = ("cookie", browser.cookie.as_str());
    let csrf = ("x-weaver-csrf", browser.csrf.as_str());
    let origin = ("origin", ORIGIN);
    for (headers, status) in [
        (vec![json_type], StatusCode::UNAUTHORIZED),
        (
            vec![json_type, ("x-api-key", "an-admin-key")],
            StatusCode::UNAUTHORIZED,
        ),
        (
            vec![json_type, ("authorization", "Bearer an-admin-key")],
            StatusCode::UNAUTHORIZED,
        ),
        (
            vec![json_type, ("authorization", &access)],
            StatusCode::UNAUTHORIZED,
        ),
        // A key beside a good session is still a key.
        (
            vec![json_type, cookie, csrf, origin, ("x-api-key", "x")],
            StatusCode::UNAUTHORIZED,
        ),
        (vec![json_type, cookie, origin], StatusCode::FORBIDDEN),
        (
            vec![
                json_type,
                cookie,
                csrf,
                ("origin", "https://elsewhere.example.test"),
            ],
            StatusCode::FORBIDDEN,
        ),
    ] {
        let answer = server
            .send("POST", "/oauth/authorize/decision", &headers, asked.clone())
            .await;
        assert_eq!(answer.status, status, "{headers:?}");
        assert!(answer.body["redirectUri"].is_null());
    }
}

#[tokio::test]
async fn allowing_an_app_needs_a_recent_password_check_and_refusing_does_not() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let client_id = server.register().await;
    let token = browser.cookie.strip_prefix("weaver_session=").unwrap();
    let hash = auth::hash_to_hex(hash_api_key(token));
    server.db.verify_browser_session_password(&hash, 1).unwrap();

    let mut asked = question(&client_id, "read");
    let due = server.decide(&browser, &asked).await;
    assert_eq!(due.status, StatusCode::PRECONDITION_REQUIRED);
    assert_eq!(due.body["code"], "REAUTH_REQUIRED");

    asked["approved"] = json!(false);
    let refused = server.decide(&browser, &asked).await;
    assert_eq!(refused.status, StatusCode::OK);
    let back = refused.text("redirectUri");
    assert_eq!(returned(&back, "error").as_deref(), Some("access_denied"));
}

#[tokio::test]
async fn a_server_without_a_login_takes_the_answer_of_its_trusted_browser() {
    let server = Server::build(false, Box::new(OsRandom));
    let client_id = server.register().await;
    let asked = question(&client_id, "control").to_string();
    let json_type = ("content-type", "application/json");
    let stranger = server
        .send(
            "POST",
            "/oauth/authorize/decision",
            &[json_type],
            asked.clone(),
        )
        .await;
    assert_eq!(stranger.status, StatusCode::UNAUTHORIZED);
    let cookie = format!("weaver_session={PROCESS_SESSION}");
    let allowed = server
        .send(
            "POST",
            "/oauth/authorize/decision",
            &[json_type, ("cookie", &cookie)],
            asked,
        )
        .await;
    assert_eq!(allowed.status, StatusCode::OK, "{}", allowed.body);
    assert!(returned(&allowed.text("redirectUri"), "code").is_some());
}

#[tokio::test]
async fn an_unknown_app_or_address_is_never_sent_anywhere() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let client_id = server.register().await;
    let mut unknown = question("nobody", "read");
    let mut no_client = question(&client_id, "read");
    no_client["clientId"] = Value::Null;
    let mut elsewhere = question(&client_id, "read");
    elsewhere["redirectUri"] = json!("https://app.example.test/linked");
    let mut no_address = question(&client_id, "read");
    no_address["redirectUri"] = Value::Null;
    for approved in [true, false] {
        for (asked, code) in [
            (&mut unknown, "invalid_client"),
            (&mut no_client, "invalid_client"),
            (&mut elsewhere, "invalid_redirect_uri"),
            (&mut no_address, "invalid_redirect_uri"),
        ] {
            asked["approved"] = json!(approved);
            let answer = server.decide(&browser, asked).await;
            answer.assert_error(code);
            assert!(answer.body["redirectUri"].is_null());
            assert!(answer.headers.get(header::LOCATION).is_none());
        }
    }
}

#[tokio::test]
async fn a_request_that_cannot_be_allowed_goes_back_with_its_error() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let client_id = server.register().await;
    for (field, value, code) in [
        ("responseType", json!("token"), "unsupported_response_type"),
        ("responseType", Value::Null, "unsupported_response_type"),
        ("scope", Value::Null, "invalid_scope"),
        ("scope", json!("everything"), "invalid_scope"),
        ("scope", json!("read control"), "invalid_scope"),
        ("codeChallengeMethod", json!("plain"), "invalid_request"),
        ("codeChallengeMethod", Value::Null, "invalid_request"),
        ("codeChallenge", Value::Null, "invalid_request"),
        ("codeChallenge", json!(&CHALLENGE[1..]), "invalid_request"),
        (
            "codeChallenge",
            json!(CHALLENGE.replace('-', "+")),
            "invalid_request",
        ),
        ("approved", json!(false), "access_denied"),
    ] {
        let mut asked = question(&client_id, "read");
        asked[field] = value;
        let answer = server.decide(&browser, &asked).await;
        assert_eq!(answer.status, StatusCode::OK, "{asked}");
        let back = answer.text("redirectUri");
        assert!(back.starts_with(&format!("{RETURN_TO}&error=")), "{back}");
        assert_eq!(returned(&back, "error").as_deref(), Some(code), "{asked}");
        assert!(returned(&back, "error_description").is_some());
        assert_eq!(returned(&back, "state").as_deref(), Some("a b&c"));
        assert_eq!(returned(&back, "code"), None);
    }

    let mut asked = question(&client_id, "read");
    asked["state"] = json!("a".repeat(512));
    let back = server.decide(&browser, &asked).await.text("redirectUri");
    assert!(returned(&back, "code").is_some());
    asked["state"] = json!("a".repeat(513));
    let back = server.decide(&browser, &asked).await.text("redirectUri");
    assert_eq!(returned(&back, "error").as_deref(), Some("invalid_request"));
    assert_eq!(returned(&back, "state"), None);
}

#[tokio::test]
async fn a_code_is_good_only_for_the_request_it_answers() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let client_id = server.register().await;
    let other = server.register().await;
    let code = server.code(&browser, &client_id, OauthScope::Read).await;
    let good = [
        ("grant_type", "authorization_code"),
        ("client_id", client_id.as_str()),
        ("code", code.as_str()),
        ("redirect_uri", RETURN_TO),
        ("code_verifier", VERIFIER),
    ];
    let wrong_verifier = "a".repeat(43);
    let long_verifier = "a".repeat(129);
    for (field, value, error) in [
        ("client_id", "nobody", "invalid_client"),
        ("client_id", &other, "invalid_grant"),
        ("code", "unknown", "invalid_grant"),
        ("code", "", "invalid_request"),
        (
            "redirect_uri",
            "https://app.example.test/linked",
            "invalid_grant",
        ),
        ("code_verifier", &wrong_verifier, "invalid_grant"),
        ("code_verifier", "short", "invalid_request"),
        ("code_verifier", &long_verifier, "invalid_request"),
        ("grant_type", "password", "unsupported_grant_type"),
    ] {
        let asked = good.map(|(name, sent)| (name, if name == field { value } else { sent }));
        let answer = server.post_form("/oauth/token", &asked).await;
        answer.assert_error(error);
        assert_eq!(answer.headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(answer.headers[header::PRAGMA], "no-cache");
    }
    for (missing, error) in [
        ("grant_type", "unsupported_grant_type"),
        ("client_id", "invalid_client"),
        ("code", "invalid_request"),
        ("redirect_uri", "invalid_request"),
        ("code_verifier", "invalid_request"),
    ] {
        let asked: Vec<_> = good
            .into_iter()
            .filter(|(name, _)| *name != missing)
            .collect();
        server
            .post_form("/oauth/token", &asked)
            .await
            .assert_error(error);
    }
    let large = "a".repeat(8 * 1024);
    let answer = server
        .post_form("/oauth/token", &[("client_id", &large)])
        .await;
    assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(server.links(), 0);
    // None of those used the code up.
    assert_eq!(
        server.exchange(&client_id, &code).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn a_code_expires() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let client_id = server.register().await;
    let in_time = server.code(&browser, &client_id, OauthScope::Read).await;
    let late = server.code(&browser, &client_id, OauthScope::Read).await;
    server.pass(CODE_TTL_SECS - 1);
    assert_eq!(
        server.exchange(&client_id, &in_time).await.status,
        StatusCode::OK
    );
    server.pass(1);
    server
        .exchange(&client_id, &late)
        .await
        .assert_error("invalid_grant");
    assert_eq!(server.links(), 1);
}

#[tokio::test]
async fn a_code_used_twice_ends_the_link_it_made() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let (_, kept) = server.link(&browser, OauthScope::Read).await;
    let client_id = server.register().await;
    let code = server.code(&browser, &client_id, OauthScope::Read).await;
    let tokens = server.exchange(&client_id, &code).await;
    let access = tokens.text("access_token");
    assert!(server.accepts(&access).await);

    server
        .exchange(&client_id, &code)
        .await
        .assert_error("invalid_grant");
    assert!(!server.accepts(&access).await);
    server
        .refresh(&client_id, &tokens.text("refresh_token"))
        .await
        .assert_error("invalid_grant");
    assert_eq!(server.links(), 1);
    assert!(server.accepts(&kept.text("access_token")).await);
}

#[tokio::test]
async fn refreshing_hands_out_a_new_pair_and_a_used_token_ends_the_link() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let (client_id, first) = server.link(&browser, OauthScope::Control).await;
    let other = server.register().await;
    let first_refresh = first.text("refresh_token");
    server
        .refresh(&other, &first_refresh)
        .await
        .assert_error("invalid_grant");
    server
        .refresh("nobody", &first_refresh)
        .await
        .assert_error("invalid_client");
    server
        .refresh(&client_id, "wvrt_unknown")
        .await
        .assert_error("invalid_grant");

    server.pass(60);
    let second = server.refresh(&client_id, &first_refresh).await;
    assert_eq!(second.status, StatusCode::OK, "{}", second.body);
    assert_eq!(second.body["scope"], "control");
    assert_ne!(second.text("access_token"), first.text("access_token"));
    let second_refresh = second.text("refresh_token");
    assert_ne!(second_refresh, first_refresh);
    let link = server.connected().remove(0);
    assert_eq!((link.created_at, link.last_used_at), (START, START + 60));

    let third = server.refresh(&client_id, &second_refresh).await;
    let access = third.text("access_token");
    assert!(server.accepts(&access).await);
    server
        .refresh(&client_id, &first_refresh)
        .await
        .assert_error("invalid_grant");
    assert!(!server.accepts(&access).await);
    server
        .refresh(&client_id, &third.text("refresh_token"))
        .await
        .assert_error("invalid_grant");
    assert_eq!(server.links(), 0);
}

#[tokio::test]
async fn tokens_expire_and_each_refresh_starts_the_time_anew() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let (client_id, first) = server.link(&browser, OauthScope::Read).await;
    let access = first.text("access_token");
    server.pass(ACCESS_TOKEN_TTL_SECS - 1);
    assert!(server.accepts(&access).await);
    server.pass(1);
    assert!(!server.accepts(&access).await);

    server.pass(REFRESH_TOKEN_TTL_SECS - ACCESS_TOKEN_TTL_SECS - 1);
    let second = server
        .refresh(&client_id, &first.text("refresh_token"))
        .await;
    assert_eq!(second.status, StatusCode::OK);
    server.pass(REFRESH_TOKEN_TTL_SECS - 1);
    let third = server
        .refresh(&client_id, &second.text("refresh_token"))
        .await;
    assert_eq!(third.status, StatusCode::OK);
    // The first pair is past its time, so its row is gone and it is unknown
    // rather than used twice.
    server
        .refresh(&client_id, &first.text("refresh_token"))
        .await
        .assert_error("invalid_grant");
    assert_eq!(server.links(), 1);
    server.pass(REFRESH_TOKEN_TTL_SECS);
    server
        .refresh(&client_id, &third.text("refresh_token"))
        .await
        .assert_error("invalid_grant");
}

// How many of `apps` are still stored with their link. Removing a link that is
// already gone answers false.
fn stored(server: &Server, apps: &[ConnectedApp]) -> usize {
    apps.iter()
        .filter(|app| server.db.delete_oauth_grant(app.grant_id).unwrap())
        .count()
}

#[tokio::test]
async fn a_link_past_its_time_is_removed_with_its_rows() {
    let _turn = login_turn().await;
    let list = "{ oauthConnectedApps { grantId } }";
    enum Write {
        Register,
        Code,
        Rotate,
    }
    for write in [Write::Register, Write::Code, Write::Rotate] {
        let server = Server::start();
        let browser = server.sign_in().await;
        let (dead_client, dead) = server.link(&browser, OauthScope::Read).await;
        let dead_link = server.connected();
        server.pass(1);
        let (live_client, live) = server.link(&browser, OauthScope::Read).await;
        let live_link = server.connected().remove(0);
        server
            .db
            .insert_api_key("admin", &hash_api_key("an-admin-key"), CallerScope::Admin)
            .unwrap();

        // The second the first link ends, it is no longer listed.
        server.pass(REFRESH_TOKEN_TTL_SECS - 1);
        assert_eq!(server.connected(), std::slice::from_ref(&live_link));
        let answer = server.graphql("an-admin-key", list).await;
        assert_eq!(
            answer.body["data"]["oauthConnectedApps"],
            json!([{"grantId": live_link.grant_id}]),
            "{}",
            answer.body
        );

        match write {
            Write::Register => {
                server.register().await;
                assert!(server.db.oauth_client(&dead_client).unwrap().is_none());
            }
            Write::Code => {
                server.code(&browser, &live_client, OauthScope::Read).await;
            }
            Write::Rotate => {
                let answer = server
                    .refresh(&live_client, &live.text("refresh_token"))
                    .await;
                assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
            }
        }
        assert!(server.db.oauth_client(&live_client).unwrap().is_some());
        assert_eq!(stored(&server, &dead_link), 0);
        // Its token names nothing now, not even a link past its time.
        let hash = hash_api_key(&dead.text("access_token"));
        assert_eq!(server.db.oauth_access_grant(&hash, START).unwrap(), None);
        assert_eq!(stored(&server, &[live_link]), 1);
    }
}

#[tokio::test]
async fn refreshing_a_link_past_its_time_removes_it() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let (client_id, tokens) = server.link(&browser, OauthScope::Read).await;
    let link = server.connected();
    server.pass(REFRESH_TOKEN_TTL_SECS);
    server
        .refresh(&client_id, &tokens.text("refresh_token"))
        .await
        .assert_error("invalid_grant");
    assert_eq!(stored(&server, &link), 0);
}

#[tokio::test]
async fn one_write_removes_a_bounded_number_of_dead_links() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    for _ in 0..=DEAD_GRANT_BATCH {
        server.link(&browser, OauthScope::Read).await;
        server.pass(1);
    }
    let links = server.connected();
    server.pass(REFRESH_TOKEN_TTL_SECS);
    assert_eq!(server.links(), 0);
    server.register().await;
    // The newest is left for the next write.
    assert_eq!(stored(&server, &links[1..]), 0);
    assert_eq!(stored(&server, &links[..1]), 1);
}

#[tokio::test]
async fn revoking_either_token_ends_the_link() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    for token in ["access_token", "refresh_token"] {
        let (client_id, tokens) = server.link(&browser, OauthScope::Read).await;
        for unknown in ["", "unknown", &format!("wvat_{}", "a".repeat(43))] {
            let answer = server.revoke(&client_id, unknown).await;
            assert_eq!(answer.status, StatusCode::OK);
        }
        assert_eq!(server.links(), 1);
        let answer = server.revoke(&client_id, &tokens.text(token)).await;
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(server.links(), 0);
        assert!(!server.accepts(&tokens.text("access_token")).await);
        server
            .refresh(&client_id, &tokens.text("refresh_token"))
            .await
            .assert_error("invalid_grant");
    }
}

#[tokio::test]
async fn an_app_revokes_only_its_own_tokens() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let (_, tokens) = server.link(&browser, OauthScope::Read).await;
    let other = server.register().await;
    let access = tokens.text("access_token");
    let unknown = server.revoke(&other, "unknown").await;
    for token in ["access_token", "refresh_token"] {
        for client_id in [other.as_str(), "nobody"] {
            let answer = server.revoke(client_id, &tokens.text(token)).await;
            assert_eq!(answer.status, StatusCode::OK);
            assert_eq!(answer.headers, unknown.headers);
            assert_eq!(answer.body, unknown.body);
        }
        server
            .post_form("/oauth/revoke", &[("token", &tokens.text(token))])
            .await
            .assert_error("invalid_client");
    }
    assert_eq!(server.links(), 1);
    assert!(server.accepts(&access).await);
}

#[tokio::test]
async fn the_operator_lists_and_removes_linked_apps() {
    let _turn = login_turn().await;
    let server = Server::start();
    let browser = server.sign_in().await;
    let (_, read) = server.link(&browser, OauthScope::Read).await;
    let (_, admin) = server.link(&browser, OauthScope::Admin).await;
    let admin = admin.text("access_token");
    let list =
        "{ oauthConnectedApps { grantId clientName redirectHost scope linkedAt lastUsedAt } }";
    let answer = server.graphql(&admin, list).await;
    let apps = answer.body["data"]["oauthConnectedApps"]
        .as_array()
        .unwrap_or_else(|| panic!("{}", answer.body))
        .clone();
    assert_eq!(apps.len(), 2);
    assert_eq!(apps[0]["scope"], "ADMIN");
    assert_eq!(
        apps[1],
        json!({
            "grantId": apps[1]["grantId"],
            "clientName": "Library",
            "redirectHost": "app.example.test",
            "scope": "READ",
            "linkedAt": START as f64 * 1000.0,
            "lastUsedAt": START as f64 * 1000.0,
        })
    );
    let page = server
        .graphql(
            &admin,
            "{ oauthConnectedApps(limit: 1, offset: 1) { scope } }",
        )
        .await;
    assert_eq!(
        page.body["data"]["oauthConnectedApps"],
        json!([{"scope": "READ"}])
    );

    let revoke = format!(
        "mutation {{ revokeOauthApp(grantId: {}) }}",
        apps[1]["grantId"]
    );
    let read = read.text("access_token");
    let refused = server.graphql(&read, &revoke).await;
    assert_eq!(refused.body["errors"][0]["extensions"]["code"], "FORBIDDEN");
    assert!(server.accepts(&read).await);
    // Not even an admin link removes a link: that is the operator's.
    let refused = server.graphql(&admin, &revoke).await;
    assert_eq!(refused.body["errors"][0]["extensions"]["code"], "FORBIDDEN");
    assert!(server.accepts(&read).await);
    server
        .db
        .insert_api_key("admin", &hash_api_key("an-admin-key"), CallerScope::Admin)
        .unwrap();
    for removed in [true, false] {
        let answer = server.graphql("an-admin-key", &revoke).await;
        assert_eq!(
            answer.body["data"]["revokeOauthApp"],
            json!(removed),
            "{}",
            answer.body
        );
    }
    assert!(!server.accepts(&read).await);
}

#[tokio::test]
async fn the_consent_page_reads_only_an_app_that_may_be_answered() {
    let server = Server::start();
    let client_id = server.register().await;
    server
        .db
        .insert_api_key("admin", &hash_api_key("an-admin-key"), CallerScope::Admin)
        .unwrap();
    for (id, address, name, code) in [
        (client_id.as_str(), RETURN_TO, json!("Library"), Value::Null),
        (
            "nobody",
            RETURN_TO,
            Value::Null,
            json!("OAUTH_CLIENT_UNKNOWN"),
        ),
        (
            &client_id,
            "https://elsewhere.example.test/",
            Value::Null,
            json!("OAUTH_REDIRECT_MISMATCH"),
        ),
    ] {
        let answer = server
            .graphql(
                "an-admin-key",
                &format!(
                    r#"{{ oauthClient(clientId: "{id}", redirectUri: "{address}") {{ name }} }}"#
                ),
            )
            .await;
        assert_eq!(answer.body["data"]["oauthClient"]["name"], name);
        assert_eq!(answer.body["errors"][0]["extensions"]["code"], code);
    }
}

#[tokio::test]
async fn nothing_is_handed_out_without_random_bytes() {
    let server = Server::build(true, Box::new(NoRandom));
    let answer = server
        .post_json(
            "/oauth/register",
            &json!({"client_name": "Library", "redirect_uris": [RETURN_TO]}),
        )
        .await;
    assert_eq!(answer.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(answer.body["error"], "server_error");
}
