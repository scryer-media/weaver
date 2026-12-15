// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The GraphQL endpoint's refusals before the schema runs: each keeps its
// status and carries a stable code a machine client can match.

use super::super::graphql::refusal;
use super::*;
use weaver_server_core::auth::api_keys::AuthApiKeysQueries;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::security::RuntimeSecurityConfig;

const VALID_KEY: &str = "fixture-graphql-key";

// A schema with no runtime data behind it. Refused requests never reach it,
// and `__typename` resolves without any.
fn bare_schema() -> weaver_server_api::WeaverSchema {
    async_graphql::Schema::build(
        weaver_server_api::QueryRoot::default(),
        weaver_server_api::MutationRoot::default(),
        weaver_server_api::SubscriptionRoot::default(),
    )
    .finish()
}

fn graphql_router(db: Database, security: Arc<RuntimeSecurityConfig>) -> Router {
    Router::new()
        .route("/graphql", post(super::super::graphql::graphql_handler))
        .layer(Extension(bare_schema()))
        .layer(Extension(RequestAuthContext {
            db,
            auth_cache: LoginAuthCache::default(),
            api_key_cache: ApiKeyCache::default(),
            session_token: SessionToken(Arc::new("fixture-process-token".to_string())),
            security,
        }))
}

fn db_with_key() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.insert_api_key("fixture-graphql", &hash_api_key(VALID_KEY), "admin")
        .unwrap();
    db
}

fn graphql_request(headers: &[(header::HeaderName, &str)]) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header(header::CONTENT_TYPE, "application/json");
    for (name, value) in headers {
        builder = builder.header(name, *value);
    }
    builder
        .body(Body::from(r#"{"query":"{ __typename }"}"#))
        .unwrap()
}

async fn send(app: Router, request: Request<Body>) -> (StatusCode, serde_json::Value) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let payload = serde_json::from_slice(&body)
        .unwrap_or_else(|error| panic!("body is not JSON ({error}): {body:?}"));
    (status, payload)
}

#[test]
fn refusal_codes_are_distinct_screaming_snake() {
    let mut seen = std::collections::BTreeSet::new();
    for code in refusal::ALL {
        assert!(seen.insert(*code), "duplicate code {code}");
        assert!(
            !code.is_empty()
                && code
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'),
            "{code} is not SCREAMING_SNAKE"
        );
    }
}

#[tokio::test]
async fn wrong_bearer_key_is_refused_with_invalid_api_key_code() {
    let app = graphql_router(db_with_key(), Arc::new(RuntimeSecurityConfig::default()));
    let (status, payload) = send(
        app,
        graphql_request(&[(header::AUTHORIZATION, "Bearer fixture-wrong-key")]),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{payload}");
    assert_eq!(payload["code"], "INVALID_API_KEY", "{payload}");
    assert!(payload["error"].is_string(), "{payload}");
}

#[tokio::test]
async fn wrong_x_api_key_is_refused_with_invalid_api_key_code() {
    let app = graphql_router(db_with_key(), Arc::new(RuntimeSecurityConfig::default()));
    let (status, payload) = send(
        app,
        graphql_request(&[(
            header::HeaderName::from_static("x-api-key"),
            "fixture-wrong-key",
        )]),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{payload}");
    assert_eq!(payload["code"], refusal::INVALID_API_KEY, "{payload}");
}

#[tokio::test]
async fn missing_credentials_are_refused_with_authentication_required_code() {
    let app = graphql_router(db_with_key(), Arc::new(RuntimeSecurityConfig::default()));
    let (status, payload) = send(app, graphql_request(&[])).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{payload}");
    assert_eq!(payload["code"], "AUTHENTICATION_REQUIRED", "{payload}");
    assert!(payload["error"].is_string(), "{payload}");
}

#[tokio::test]
async fn browser_session_without_csrf_is_refused_with_browser_verification_code() {
    let db = db_with_key();
    let security = Arc::new(RuntimeSecurityConfig::default());
    security.apply_stored_access_policy_revision(None, None, false);
    assert!(security.authenticated_access_mode());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let browser_token = "fixture-graphql-browser";
    db.create_browser_session(
        &weaver_server_core::auth::BrowserSession {
            token_hash: hash_api_key(browser_token)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
            csrf_verifier: "fixture-csrf".to_string(),
            origin: "http://localhost".to_string(),
            client_ip: None,
            remembered: false,
            created_at: now,
            expires_at: now + 3_600,
            revoked_at: None,
        },
        weaver_server_core::auth::repository::SessionPassword::Checked,
    )
    .unwrap();
    let app = graphql_router(db, security);
    let (status, payload) = send(
        app,
        graphql_request(&[
            (header::COOKIE, "weaver_session=fixture-graphql-browser"),
            (header::ORIGIN, "http://localhost"),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{payload}");
    assert_eq!(
        payload["code"], "BROWSER_VERIFICATION_REQUIRED",
        "{payload}"
    );
}

// A browser that signs out everywhere, or changes the password, signs itself
// out with it: the answer marks it, so a trusted proxy does not sign it
// straight back in. A request that changes nothing marks nobody.
#[tokio::test]
async fn a_mutation_that_signs_the_browser_out_marks_it() {
    const PASSWORD: &str = "fixture-old-password";
    let hex = |raw: &str| -> String {
        hash_api_key(raw)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    };
    let change = format!(
        r#"mutation {{ changePassword(currentPassword: "{PASSWORD}", newPassword: "fixture-new-password") }}"#
    );
    for (query, signs_out) in [
        ("{ __typename }", false),
        ("mutation { signOutAll }", true),
        (change.as_str(), true),
    ] {
        let db = Database::open_in_memory().unwrap();
        let security = RuntimeSecurityConfig::default();
        security.apply_stored_access_policy_revision(None, None, false);
        let auth_cache = LoginAuthCache::default();
        auth_cache.replace(Some(weaver_server_core::auth::CachedLoginAuth::new(
            "admin",
            weaver_server_core::auth::hash_password(PASSWORD).unwrap(),
            &weaver_server_core::auth::SigningKeys::for_database(&db).unwrap(),
        )));
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        db.create_browser_session(
            &weaver_server_core::auth::BrowserSession {
                token_hash: hex("fixture-marked-browser"),
                csrf_verifier: hex("fixture-marked-csrf"),
                origin: "http://localhost".to_string(),
                client_ip: None,
                remembered: false,
                created_at: now,
                expires_at: now + 3_600,
                revoked_at: None,
            },
            weaver_server_core::auth::repository::SessionPassword::Checked,
        )
        .unwrap();
        let schema = async_graphql::Schema::build(
            weaver_server_api::QueryRoot::default(),
            weaver_server_api::MutationRoot::default(),
            weaver_server_api::SubscriptionRoot::default(),
        )
        .data(db.clone())
        .data(security.clone())
        .data(auth_cache.clone())
        .finish();
        let app = Router::new()
            .route("/graphql", post(super::super::graphql::graphql_handler))
            .layer(Extension(schema))
            .layer(Extension(super::super::assets::BaseUrl(Arc::new(
                "/weaver".to_string(),
            ))))
            .layer(Extension(RequestAuthContext {
                db: db.clone(),
                auth_cache,
                api_key_cache: ApiKeyCache::default(),
                session_token: SessionToken(Arc::new("fixture-process-token".to_string())),
                security: Arc::new(security),
            }));
        let request = Request::post("/graphql")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::COOKIE, "weaver_session=fixture-marked-browser")
            .header(header::ORIGIN, "http://localhost")
            .header("x-weaver-csrf", "fixture-marked-csrf")
            .body(Body::from(
                serde_json::json!({ "query": query }).to_string(),
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        let cookies: Vec<String> = response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|value| value.to_str().unwrap().to_owned())
            .collect();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(payload["errors"].is_null(), "{query}: {payload}");
        let expected: &[&str] = if signs_out {
            &["weaver_signed_out=1; Path=/weaver; HttpOnly; SameSite=Strict"]
        } else {
            &[]
        };
        assert_eq!(cookies, expected, "{query}");
        assert_eq!(
            db.browser_session_revoked(&hex("fixture-marked-browser"), now)
                .unwrap(),
            signs_out,
            "{query}"
        );
    }
}

#[tokio::test]
async fn valid_bearer_key_reaches_the_schema() {
    let app = graphql_router(db_with_key(), Arc::new(RuntimeSecurityConfig::default()));
    let (status, payload) = send(
        app,
        graphql_request(&[(header::AUTHORIZATION, &format!("Bearer {VALID_KEY}"))]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{payload}");
    assert_eq!(payload["data"]["__typename"], "QueryRoot", "{payload}");
}

// A body that counts the bytes the server pulls from it. Each chunk is
// counted when it is handed over, so a body nobody reads counts zero.
fn counted_body(chunks: Vec<Vec<u8>>, pulled: Arc<std::sync::atomic::AtomicUsize>) -> Body {
    use async_graphql::futures_util::StreamExt;
    Body::from_stream(
        async_graphql::futures_util::stream::iter(chunks).map(move |chunk| {
            pulled.fetch_add(chunk.len(), std::sync::atomic::Ordering::SeqCst);
            Ok::<_, std::io::Error>(Bytes::from(chunk))
        }),
    )
}

fn security_with_nzb_limit(limit: u64) -> Arc<RuntimeSecurityConfig> {
    let mut security = RuntimeSecurityConfig::default();
    security.nzb_upload_limit_bytes = limit;
    Arc::new(security)
}

#[tokio::test]
async fn a_refused_key_costs_no_body_read() {
    let pulled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = graphql_router(db_with_key(), Arc::new(RuntimeSecurityConfig::default()));
    let mut chunks = vec![br#"{"query":"{ __typename }"}"#.to_vec()];
    chunks.extend(std::iter::repeat_n(vec![b' '; 64 * 1024], 16));
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-api-key", "fixture-wrong-key")
        .body(counted_body(chunks, pulled.clone()))
        .unwrap();
    let (status, payload) = send(app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{payload}");
    assert_eq!(payload["code"], refusal::INVALID_API_KEY, "{payload}");
    assert_eq!(pulled.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn no_credentials_cost_no_body_read() {
    let pulled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = graphql_router(db_with_key(), Arc::new(RuntimeSecurityConfig::default()));
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header(header::CONTENT_TYPE, "application/json")
        .body(counted_body(
            vec![br#"{"query":"{ __typename }"}"#.to_vec()],
            pulled.clone(),
        ))
        .unwrap();
    let (status, payload) = send(app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{payload}");
    assert_eq!(
        payload["code"],
        refusal::AUTHENTICATION_REQUIRED,
        "{payload}"
    );
    assert_eq!(pulled.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_browser_cookie_with_a_refused_key_is_still_refused() {
    let security = Arc::new(RuntimeSecurityConfig::default());
    security.apply_stored_access_policy_revision(None, None, false);
    let app = graphql_router(db_with_key(), security);
    let (status, payload) = send(
        app,
        graphql_request(&[
            (header::COOKIE, "weaver_session=fixture-graphql-browser"),
            (header::ORIGIN, "http://localhost"),
            (
                header::HeaderName::from_static("x-api-key"),
                "fixture-wrong-key",
            ),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{payload}");
    assert_eq!(payload["code"], refusal::INVALID_API_KEY, "{payload}");
}

#[tokio::test]
async fn a_declared_length_over_the_cap_is_refused_unread() {
    let security = security_with_nzb_limit(30);
    let cap = super::super::graphql::body_limit(&security);
    let pulled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = graphql_router(db_with_key(), security);
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {VALID_KEY}"))
        .header(header::CONTENT_LENGTH, (cap + 1).to_string())
        .body(counted_body(
            vec![br#"{"query":"{ __typename }"}"#.to_vec()],
            pulled.clone(),
        ))
        .unwrap();
    let (status, payload) = send(app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{payload}");
    assert_eq!(payload["code"], refusal::REQUEST_TOO_LARGE, "{payload}");
    assert_eq!(pulled.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_undeclared_body_past_the_cap_is_cut_off() {
    let security = security_with_nzb_limit(30);
    let cap = usize::try_from(super::super::graphql::body_limit(&security)).unwrap();
    let pulled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = graphql_router(db_with_key(), security);
    let mut chunks = vec![br#"{"query":"{ __typename }"}"#.to_vec()];
    let chunk = 64 * 1024;
    // Enough padding to pass the cap, and as much again behind it.
    chunks.extend(std::iter::repeat_n(vec![b' '; chunk], 2 * cap / chunk + 2));
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {VALID_KEY}"))
        .body(counted_body(chunks, pulled.clone()))
        .unwrap();
    let (status, payload) = send(app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{payload}");
    assert_eq!(payload["code"], refusal::REQUEST_TOO_LARGE, "{payload}");
    let pulled = pulled.load(std::sync::atomic::Ordering::SeqCst);
    assert!(pulled <= cap + chunk, "pulled {pulled} past a cap of {cap}");
}

#[tokio::test]
async fn a_body_of_exactly_the_cap_is_read() {
    let security = security_with_nzb_limit(30);
    let cap = usize::try_from(super::super::graphql::body_limit(&security)).unwrap();
    let app = graphql_router(db_with_key(), security);
    let mut body = br#"{"query":"{ __typename }"}"#.to_vec();
    body.resize(cap, b' ');
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {VALID_KEY}"))
        .body(Body::from(body))
        .unwrap();
    let (status, payload) = send(app, request).await;
    assert_eq!(status, StatusCode::OK, "{payload}");
    assert_eq!(payload["data"]["__typename"], "QueryRoot", "{payload}");
}

#[test]
fn the_cap_fits_an_nzb_at_the_upload_limit_sent_inline() {
    let security = RuntimeSecurityConfig::default();
    let limit = security.nzb_upload_limit_bytes;
    let base64 = limit.div_ceil(3) * 4;
    // The inline text plus the JSON around it, and a multipart upload of the
    // same NZB, both fit.
    assert!(super::super::graphql::body_limit(&security) >= base64 + 64 * 1024);
}
