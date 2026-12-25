// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An in-process mock OpenID Connect provider with keys made in the test. It
// answers behind `OidcHttp`, so no socket is opened.

#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{self, EcdsaKeyPair, KeyPair};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use tokio::sync::oneshot;
use weaver_json::{Value, json};
use weaver_server_oidc::claims::GroupsClaimName;
use weaver_server_oidc::metadata::ProviderMetadata;
use weaver_server_oidc::token::{BackChannelLogout, IdTokenClaims, IdTokenExpectations};
use weaver_server_oidc::{
    GroupsUse, OidcError, OidcHttp, OidcProvider, OidcRequest, OidcResponse, OsRandom,
    PendingSignIn, ProviderSettings, RequestBody, Secret, SignInStart, TransportError,
    VerifiedIdentity,
};

pub const CLIENT_ID: &str = "weaver-client";
pub const CLIENT_SECRET: &str = "client-secret-value-0123456789";
pub const REDIRECT_URI: &str = "https://weaver.example.test/auth/oidc/callback";
pub const SUBJECT: &str = "subject-0001";
pub const NOW_SECS: u64 = 1_800_000_000;
pub const DISCOVERY: &str = "/app/.well-known/openid-configuration";
const BASE: &str = "https://idp.example.test";

pub fn now() -> SystemTime {
    at(0)
}

pub fn at(offset_secs: i64) -> SystemTime {
    let secs = NOW_SECS.checked_add_signed(offset_secs).unwrap();
    UNIX_EPOCH + Duration::from_secs(secs)
}

pub fn now_secs() -> i64 {
    i64::try_from(NOW_SECS).unwrap()
}

pub fn b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

// A compact JWS with `header` and `claims`, signed by `sign` over the
// signing input.
pub fn jws(header: &Value, claims: &Value, sign: impl Fn(&[u8]) -> Vec<u8>) -> String {
    let input = format!(
        "{}.{}",
        b64(header.to_string().as_bytes()),
        b64(claims.to_string().as_bytes())
    );
    let signature = sign(input.as_bytes());
    format!("{input}.{}", b64(&signature))
}

// A compact JWS from raw header and claims JSON text, for members a
// `weaver_json::Value` cannot hold twice.
pub fn jws_raw(header: &str, claims: &str, sign: impl Fn(&[u8]) -> Vec<u8>) -> String {
    let input = format!("{}.{}", b64(header.as_bytes()), b64(claims.as_bytes()));
    let signature = sign(input.as_bytes());
    format!("{input}.{}", b64(&signature))
}

// A P-256 signing key with a key id.
pub struct EcKey {
    pub kid: String,
    pair: EcdsaKeyPair,
}

impl EcKey {
    pub fn new(kid: &str) -> Self {
        Self {
            kid: kid.to_string(),
            pair: EcdsaKeyPair::generate(&signature::ECDSA_P256_SHA256_FIXED_SIGNING).unwrap(),
        }
    }

    pub fn jwk(&self) -> Value {
        let point = self.pair.public_key().as_ref();
        assert_eq!(point.len(), 65);
        json!({
            "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": self.kid,
            "x": b64(&point[1..33]), "y": b64(&point[33..65]),
        })
    }

    pub fn raw_sign(&self, input: &[u8]) -> Vec<u8> {
        self.pair
            .sign(&SystemRandom::new(), input)
            .unwrap()
            .as_ref()
            .to_vec()
    }

    pub fn sign(&self, claims: &Value) -> String {
        self.sign_with_header(
            &json!({"alg": "ES256", "kid": self.kid, "typ": "JWT"}),
            claims,
        )
    }

    pub fn sign_with_header(&self, header: &Value, claims: &Value) -> String {
        jws(header, claims, |input| self.raw_sign(input))
    }
}

// HMAC-SHA256 of `input` keyed with `key`, for algorithm-confusion tokens.
pub fn hs256(key: &[u8], input: &[u8]) -> Vec<u8> {
    let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, key);
    aws_lc_rs::hmac::sign(&key, input).as_ref().to_vec()
}

// `at_hash` of an access token under an SHA-256 algorithm.
pub fn at_hash(access_token: &str) -> String {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, access_token.as_bytes());
    b64(&digest.as_ref()[..16])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
}

// What a stub answers.
pub enum Reply {
    Answer(OidcResponse),
    Fail(TransportError),
    // Says that the request arrived, then never answers.
    Hang(oneshot::Sender<()>),
}

impl Reply {
    pub fn json(status: u16, body: Value) -> Self {
        Self::raw(status, body.to_string(), "application/json")
    }

    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Self::raw(status, body.into(), "text/plain")
    }

    pub fn raw(status: u16, body: String, content_type: &str) -> Self {
        Self::Answer(OidcResponse {
            status,
            content_type: Some(content_type.to_string()),
            body: body.into_bytes(),
        })
    }
}

struct Stub {
    method: Method,
    url: String,
    once: bool,
    reply: Reply,
}

// Answers from the first stub, in the order added, that matches the request.
#[derive(Default)]
pub struct MockHttp {
    stubs: Mutex<Vec<Stub>>,
    requests: Mutex<Vec<OidcRequest>>,
}

impl MockHttp {
    fn answer(&self, request: &OidcRequest) -> Reply {
        let method = match request.body {
            RequestBody::None => Method::Get,
            RequestBody::Form(_) => Method::Post,
        };
        self.requests.lock().unwrap().push(request.clone());
        let mut stubs = self.stubs.lock().unwrap();
        let Some(at) = stubs
            .iter()
            .position(|stub| stub.method == method && stub.url == request.url.as_str())
        else {
            return Reply::text(404, "");
        };
        if stubs[at].once {
            return stubs.remove(at).reply;
        }
        match &stubs[at].reply {
            Reply::Answer(response) => Reply::Answer(response.clone()),
            Reply::Fail(error) => Reply::Fail(*error),
            Reply::Hang(_) => panic!("a hanging stub answers once"),
        }
    }
}

#[async_trait]
impl OidcHttp for MockHttp {
    async fn send(&self, request: OidcRequest) -> Result<OidcResponse, TransportError> {
        let limit = request.limit;
        match self.answer(&request) {
            Reply::Answer(response) if response.body.len() > limit => Err(TransportError::TooLarge),
            Reply::Answer(response) => Ok(response),
            Reply::Fail(error) => Err(error),
            Reply::Hang(arrived) => {
                arrived.send(()).unwrap();
                std::future::pending().await
            }
        }
    }
}

// The provider client under test, joined to the mock it talks to.
pub struct TestProvider {
    provider: OidcProvider,
    http: Arc<MockHttp>,
}

impl TestProvider {
    pub async fn metadata(&self, now: SystemTime) -> Result<Arc<ProviderMetadata>, OidcError> {
        self.provider.metadata(&*self.http, now).await
    }

    pub async fn check(&self, now: SystemTime) -> Result<Arc<ProviderMetadata>, OidcError> {
        self.provider.check(&*self.http, now).await
    }

    pub async fn start_sign_in(&self, now: SystemTime) -> Result<SignInStart, OidcError> {
        self.provider
            .start_sign_in(&*self.http, REDIRECT_URI, &OsRandom, now)
            .await
    }

    pub async fn finish_sign_in(
        &self,
        callback: &[(String, String)],
        pending: &PendingSignIn,
        now: SystemTime,
    ) -> Result<VerifiedIdentity, OidcError> {
        self.finish_sign_in_for(callback, pending, GroupsUse::Needed, now)
            .await
    }

    pub async fn finish_sign_in_for(
        &self,
        callback: &[(String, String)],
        pending: &PendingSignIn,
        groups_use: GroupsUse,
        now: SystemTime,
    ) -> Result<VerifiedIdentity, OidcError> {
        self.provider
            .finish_sign_in(&*self.http, callback, pending, groups_use, now)
            .await
    }

    pub async fn verify_id_token(
        &self,
        id_token: &str,
        expected: &IdTokenExpectations<'_>,
        now: SystemTime,
    ) -> Result<IdTokenClaims, OidcError> {
        self.provider
            .verify_id_token(&*self.http, id_token, expected, now)
            .await
    }

    pub async fn verify_logout_token(
        &self,
        logout_token: &str,
        now: SystemTime,
    ) -> Result<BackChannelLogout, OidcError> {
        self.provider
            .verify_logout_token(&*self.http, logout_token, now)
            .await
    }
}

pub struct Idp {
    pub http: Arc<MockHttp>,
    // The issuer as the provider reports it.
    pub issuer: String,
}

impl Idp {
    pub fn start() -> Self {
        Self {
            http: Arc::new(MockHttp::default()),
            issuer: format!("{BASE}/app/"),
        }
    }

    // The address of `route`; a full address stays as it is.
    pub fn url(&self, route: &str) -> String {
        if route.starts_with('/') {
            format!("{BASE}{route}")
        } else {
            route.to_string()
        }
    }

    pub fn on(&self, method: Method, route: &str, reply: Reply) {
        self.add(method, route, false, reply);
    }

    pub fn once(&self, method: Method, route: &str, reply: Reply) {
        self.add(method, route, true, reply);
    }

    fn add(&self, method: Method, route: &str, once: bool, reply: Reply) {
        let url = self.url(route);
        self.http.stubs.lock().unwrap().push(Stub {
            method,
            url,
            once,
            reply,
        });
    }

    pub fn discovery(&self) -> Value {
        json!({
            "issuer": self.issuer,
            "authorization_endpoint": self.url("/authorize"),
            "token_endpoint": self.url("/token"),
            "jwks_uri": self.url("/jwks"),
            "userinfo_endpoint": self.url("/userinfo"),
            "response_types_supported": ["code"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256", "ES256"],
            "code_challenge_methods_supported": ["S256"],
            "scopes_supported": ["openid", "profile", "email", "groups"],
            "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"],
            "backchannel_logout_supported": true,
        })
    }

    pub fn mount_discovery(&self, document: Value) {
        self.on(Method::Get, DISCOVERY, Reply::json(200, document));
    }

    pub fn jwks(keys: &[&EcKey]) -> Value {
        json!({"keys": keys.iter().map(|key| key.jwk()).collect::<Vec<_>>()})
    }

    pub fn mount_jwks(&self, keys: &[&EcKey]) {
        self.on(Method::Get, "/jwks", Reply::json(200, Self::jwks(keys)));
    }

    // Discovery and keys with the defaults.
    pub fn ready(&self, key: &EcKey) {
        self.mount_discovery(self.discovery());
        self.mount_jwks(&[key]);
    }

    pub fn settings(&self) -> ProviderSettings {
        ProviderSettings {
            issuer: self.issuer.clone(),
            client_id: CLIENT_ID.into(),
            client_secret: Secret::new(CLIENT_SECRET),
            extra_scopes: vec![],
            groups_claim: GroupsClaimName::default(),
        }
    }

    pub fn provider(&self) -> TestProvider {
        self.provider_with(self.settings())
    }

    pub fn provider_with(&self, settings: ProviderSettings) -> TestProvider {
        TestProvider {
            provider: OidcProvider::new(settings).unwrap(),
            http: Arc::clone(&self.http),
        }
    }

    // ID token claims valid at `now` for `nonce`.
    pub fn id_claims(&self, nonce: &str) -> Value {
        json!({
            "iss": self.issuer,
            "aud": CLIENT_ID,
            "sub": SUBJECT,
            "exp": now_secs() + 300,
            "iat": now_secs(),
            "nonce": nonce,
            "name": "Synthetic Person",
            "preferred_username": "synthetic",
            "email": "synthetic@example.test",
            "email_verified": false,
        })
    }

    // Logout token claims valid at `now`.
    pub fn logout_claims(&self) -> Value {
        json!({
            "iss": self.issuer,
            "aud": CLIENT_ID,
            "sub": SUBJECT,
            "sid": "session-1",
            "iat": now_secs(),
            "exp": now_secs() + 120,
            "jti": "jti-0001",
            "events": {"http://schemas.openid.net/event/backchannel-logout": {}},
        })
    }

    pub fn requests_to(&self, route: &str) -> usize {
        self.requests_at(route).len()
    }

    pub fn requests_at(&self, route: &str) -> Vec<OidcRequest> {
        let url = self.url(route);
        self.http
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.url.as_str() == url)
            .cloned()
            .collect()
    }
}

// `claims` with every time claim moved by `offset` seconds, so a token
// built for `now` is valid at `at(offset)`.
pub fn shifted(mut claims: Value, offset: i64) -> Value {
    for name in ["iat", "exp", "nbf"] {
        if let Some(value) = claims.get(name).and_then(Value::as_i64) {
            claims.as_object_mut().unwrap().insert(name, value + offset);
        }
    }
    claims
}
