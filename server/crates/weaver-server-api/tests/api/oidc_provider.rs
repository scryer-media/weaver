// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sign-in provider's settings over GraphQL.

#[path = "../../../weaver-server-oidc/tests/support/mod.rs"]
mod support;

use std::sync::Arc;

use graphql_turbo::Response;
use serde_json::{Value, json};
use support::{CLIENT_ID, CLIENT_SECRET, DISCOVERY, EcKey, Idp, Method, Reply, SUBJECT};
use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_core::auth::oidc_sign_in::{OidcSignIn, ProviderConnector, SystemClock};
use weaver_server_core::auth::repository::{AuthRepositoryQueries, BrowserSession};
use weaver_server_core::auth::{CallerScope, OidcProviderQueries, SignInMethod, hash_api_key};
use weaver_server_oidc::{OidcError, OidcHttp, OsRandom, TransportError};

use crate::common::{TestHarness, local_request};

struct Mocked(Arc<support::MockHttp>);

impl ProviderConnector for Mocked {
    fn connect(&self, _: Option<&str>) -> Result<Arc<dyn OidcHttp>, OidcError> {
        Ok(Arc::clone(&self.0) as Arc<dyn OidcHttp>)
    }
}

struct Api {
    harness: TestHarness,
    service: OidcSignIn,
    idp: Idp,
}

const PROVIDER: &str = "provider { displayName issuer clientId hasClientSecret extraScopes groupsClaim requiredGroup allowedSubject hasCaCertificate enabled passwordLoginDisabled }";

impl Api {
    async fn new() -> Self {
        let idp = Idp::start();
        idp.ready(&EcKey::new("k"));
        Self {
            harness: TestHarness::new().await,
            service: OidcSignIn::new(Mocked(Arc::clone(&idp.http)), SystemClock, OsRandom),
            idp,
        }
    }

    // Runs `query` for a browser whose session was signed in `by`, and checks
    // that the answer never carries the client secret.
    async fn run(&self, query: &str, input: Value, by: SignInMethod) -> Response {
        let token = format!("session-{by:?}");
        let hash = hash_api_key(&token);
        let token_hash = hex::encode(hash);
        let now = self.service.now();
        let db = &self.harness.db;
        if db
            .get_active_browser_session(&token_hash, now)
            .unwrap()
            .is_none()
        {
            db.create_browser_session(&BrowserSession {
                token_hash: token_hash.clone(),
                csrf_verifier: token_hash,
                origin: "http://localhost".into(),
                client_ip: None,
                remembered: false,
                created_at: now,
                expires_at: now + 3_600,
                revoked_at: None,
                sign_in: by,
            })
            .unwrap();
        }
        let request = local_request(query)
            .variables(
                serde_json::from_value::<graphql_turbo::Variables>(json!({"input": input}))
                    .unwrap(),
            )
            .data(self.service.clone())
            .data(CallerScope::Admin)
            .data(CallerIdentity::Jwt(hash));
        let response = self.harness.schema.execute(request).await;
        let text = serde_json::to_string(&response).unwrap();
        assert!(!text.contains(CLIENT_SECRET), "{text}");
        response
    }

    async fn save(&self, input: Value, by: SignInMethod) -> Response {
        let query = format!(
            "mutation($input: OidcProviderInput!) {{ saveOidcProvider(input: $input) {{ {PROVIDER} }} }}"
        );
        self.run(&query, input, by).await
    }

    async fn test(&self, input: Value) -> Value {
        let query = "mutation($input: OidcProviderInput!) { testOidcProvider(input: $input) { ok step reason code } }";
        let answer = self.run(query, input, SignInMethod::Password).await;
        assert!(answer.errors.is_empty(), "{:?}", answer.errors);
        serde_json::to_value(&answer.data).unwrap()["testOidcProvider"].clone()
    }

    fn input(&self) -> Value {
        json!({
            "displayName": "Home", "issuer": self.idp.issuer, "clientId": CLIENT_ID,
            "clientSecret": CLIENT_SECRET, "allowedSubject": SUBJECT, "enabled": true,
        })
    }
}

fn code(response: &Response) -> String {
    let extensions = response.errors[0].extensions();
    match extensions.get("code") {
        Some(graphql_turbo::Value::String(code)) => code.clone(),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn the_provider_is_saved_shown_and_removed_without_its_secret() {
    let api = Api::new().await;
    let query = format!("{{ oidcSettings {{ {PROVIDER} }} }}");
    let password = SignInMethod::Password;
    let empty = api.run(&query, Value::Null, password.clone()).await;
    assert_eq!(
        serde_json::to_value(&empty.data).unwrap(),
        json!({"oidcSettings": {"provider": null}})
    );

    let mut input = api.input();
    input["extraScopes"] = json!(["offline_access"]);
    let saved = api.save(input.clone(), password.clone()).await;
    let expected = json!({"provider": {
        "displayName": "Home", "issuer": api.idp.issuer, "clientId": CLIENT_ID,
        "hasClientSecret": true, "extraScopes": ["offline_access"], "groupsClaim": "groups",
        "requiredGroup": null, "allowedSubject": SUBJECT, "hasCaCertificate": false,
        "enabled": true, "passwordLoginDisabled": false,
    }});
    assert!(saved.errors.is_empty(), "{:?}", saved.errors);
    assert_eq!(
        serde_json::to_value(&saved.data).unwrap()["saveOidcProvider"],
        expected
    );
    let shown = api.run(&query, Value::Null, password.clone()).await;
    assert_eq!(
        serde_json::to_value(&shown.data).unwrap()["oidcSettings"],
        expected
    );

    // Left out, the secret stays.
    input.as_object_mut().unwrap().remove("clientSecret");
    let again = api.save(input, password.clone()).await;
    assert!(again.errors.is_empty(), "{:?}", again.errors);
    let stored = api.harness.db.oidc_provider().unwrap().unwrap();
    assert!(stored.client_secret.matches(CLIENT_SECRET));

    let link = api
        .run(
            "mutation { startOidcSubjectLink }",
            Value::Null,
            password.clone(),
        )
        .await;
    assert_eq!(
        serde_json::to_value(&link.data).unwrap()["startOidcSubjectLink"],
        "/auth/oidc/start?link=1"
    );
    for removed in [true, false] {
        let answer = api
            .run(
                "mutation { deleteOidcProvider }",
                Value::Null,
                password.clone(),
            )
            .await;
        assert_eq!(
            serde_json::to_value(&answer.data).unwrap()["deleteOidcProvider"],
            removed
        );
    }
    let link = api
        .run(
            "mutation { startOidcSubjectLink }",
            Value::Null,
            password.clone(),
        )
        .await;
    assert_eq!(code(&link), "NOT_FOUND");
}

#[tokio::test]
async fn a_refused_save_names_its_code_and_step() {
    let api = Api::new().await;
    let mut open = api.input();
    open["allowedSubject"] = Value::Null;
    let refused = api.save(open, SignInMethod::Password).await;
    assert_eq!(code(&refused), "OIDC_GATE_REQUIRED");

    let mut only = api.input();
    only["passwordLoginDisabled"] = json!(true);
    let refused = api.save(only.clone(), SignInMethod::Password).await;
    assert_eq!(code(&refused), "OIDC_SESSION_REQUIRED");
    let saved = api
        .save(
            only,
            SignInMethod::Oidc {
                subject: SUBJECT.into(),
            },
        )
        .await;
    assert!(saved.errors.is_empty(), "{:?}", saved.errors);

    let mut insecure = api.input();
    insecure["issuer"] = json!("http://idp.example.test/");
    let refused = api.save(insecure, SignInMethod::Password).await;
    assert_eq!(code(&refused), "OIDC_ISSUER_INVALID");
    assert_eq!(
        refused.errors[0].extensions().get("step"),
        Some(&graphql_turbo::Value::Enum(graphql_turbo::Name::new(
            "SETTINGS"
        )))
    );
}

#[tokio::test]
async fn a_test_names_the_step_it_stopped_at_and_saves_nothing() {
    let api = Api::new().await;
    assert_eq!(
        api.test(api.input()).await,
        json!({"ok": true, "step": null, "reason": null, "code": null})
    );
    assert!(api.harness.db.oidc_provider().unwrap().is_none());

    let idp = Idp::start();
    idp.on(Method::Get, DISCOVERY, Reply::Fail(TransportError::Tls));
    let api = Api {
        service: OidcSignIn::new(Mocked(idp.http), SystemClock, OsRandom),
        ..api
    };
    assert_eq!(
        api.test(api.input()).await,
        json!({
            "ok": false, "step": "TLS", "reason": "OAUTH_PROVIDER_TLS",
            "code": "OAUTH_PROVIDER_TLS",
        })
    );
}

#[tokio::test]
async fn only_an_administrator_reaches_the_provider() {
    let api = Api::new().await;
    for scope in [CallerScope::Read, CallerScope::Control] {
        for query in [
            "{ oidcSettings { provider { issuer } } }",
            "mutation { deleteOidcProvider }",
            "mutation { startOidcSubjectLink }",
        ] {
            let refused = api.harness.execute_as(query, scope).await;
            assert_eq!(code(&refused), "FORBIDDEN");
        }
    }
}
