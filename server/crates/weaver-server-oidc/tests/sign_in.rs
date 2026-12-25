// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod support;

use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use support::*;
use weaver_json::{Value, json};
use weaver_server_oidc::claims::{GroupsClaim, GroupsClaimName, GroupsClaimProblem};
use weaver_server_oidc::{
    Endpoint, GroupsUse, OidcError, OidcProvider, OidcRequest, PendingSignIn, ProviderErrorCode,
    RequestBody, VerifiedIdentity,
};

const ACCESS_TOKEN: &str = "access-token-0001";
const CODE: &str = "authorization-code-0001";

async fn started(provider: &TestProvider) -> (HashMap<String, String>, PendingSignIn) {
    let start = provider.start_sign_in(now()).await.unwrap();
    let query = start.url.query_pairs().into_owned().collect();
    (query, start.pending)
}

fn callback(pending: &PendingSignIn, iss: Option<&str>) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("code".to_string(), CODE.to_string()),
        ("state".to_string(), pending.state.expose().to_string()),
    ];
    if let Some(iss) = iss {
        pairs.push(("iss".into(), iss.into()));
    }
    pairs
}

fn mount_token(idp: &Idp, body: Value) {
    idp.on(Method::Post, "/token", Reply::json(200, body));
}

fn token_body(id_token: &str) -> Value {
    json!({"access_token": ACCESS_TOKEN, "token_type": "Bearer", "expires_in": 300, "id_token": id_token})
}

fn mount_userinfo(idp: &Idp, body: Value) {
    idp.on(Method::Get, "/userinfo", Reply::json(200, body));
}

async fn sign_in_with(
    idp: &Idp,
    key: &EcKey,
    edit: impl FnOnce(&mut weaver_json::Map),
) -> Result<VerifiedIdentity, OidcError> {
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;
    let mut claims = idp.id_claims(pending.nonce.expose());
    edit(claims.as_object_mut().unwrap());
    mount_token(idp, token_body(&key.sign(&claims)));
    provider
        .finish_sign_in(&callback(&pending, None), &pending, now())
        .await
}

#[tokio::test]
async fn the_authorization_request_carries_pkce_state_nonce_and_scopes() {
    let idp = Idp::start();
    idp.ready(&EcKey::new("k"));
    let mut settings = idp.settings();
    settings.extra_scopes = vec!["offline_access".into(), "email".into()];
    let provider = idp.provider_with(settings);
    let start = provider.start_sign_in(now()).await.unwrap();
    let query: HashMap<String, String> = start.url.query_pairs().into_owned().collect();
    assert_eq!(start.url.path(), "/authorize");
    assert_eq!(query["response_type"], "code");
    assert_eq!(query["client_id"], CLIENT_ID);
    assert_eq!(query["redirect_uri"], REDIRECT_URI);
    assert_eq!(query["scope"], "openid profile email groups offline_access");
    assert_eq!(query["state"], start.pending.state.expose());
    assert_eq!(query["nonce"], start.pending.nonce.expose());
    assert_eq!(query["code_challenge_method"], "S256");
    assert_eq!(
        query["code_challenge"],
        weaver_server_oidc::pkce::s256_challenge(start.pending.code_verifier.expose())
    );
    assert_eq!(start.pending.redirect_uri.as_str(), REDIRECT_URI);
    assert_ne!(start.pending.state.expose(), start.pending.nonce.expose());
    let debug = format!("{start:?}");
    for value in [
        start.pending.state.expose(),
        start.pending.nonce.expose(),
        start.pending.code_verifier.expose(),
        query["code_challenge"].as_str(),
    ] {
        assert!(!debug.contains(value), "{debug}");
    }
    assert!(debug.contains("/authorize?<redacted>"), "{debug}");
}

#[tokio::test]
async fn groups_scope_is_only_asked_for_when_listed() {
    let idp = Idp::start();
    let mut document = idp.discovery();
    document
        .as_object_mut()
        .unwrap()
        .insert("scopes_supported", json!(["openid", "profile", "email"]));
    idp.mount_discovery(document);
    let (query, _) = started(&idp.provider()).await;
    assert_eq!(query["scope"], "openid profile email");
}

#[tokio::test]
async fn a_full_sign_in_with_groups_from_userinfo() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;

    let id_token = key.sign(&idp.id_claims(pending.nonce.expose()));
    let basic = STANDARD.encode(format!("{CLIENT_ID}:{CLIENT_SECRET}"));
    idp.on(
        Method::Post,
        "/token",
        Reply::json(200, token_body(&id_token)),
    );
    mount_userinfo(&idp, json!({"sub": SUBJECT, "groups": ["media", "admins"]}));

    let sign_in = provider
        .finish_sign_in(&callback(&pending, None), &pending, now())
        .await
        .unwrap();
    assert_eq!(sign_in.issuer, idp.issuer);
    assert_eq!(sign_in.subject, SUBJECT);
    assert_eq!(
        sign_in.groups,
        GroupsClaim::Present {
            groups: vec!["media".into(), "admins".into()],
            skipped: 0
        }
    );
    assert!(sign_in.used_userinfo);

    let exchanges = idp.requests_at("/token");
    assert_eq!(exchanges.len(), 1);
    assert_eq!(
        exchanges[0].authorization.as_ref().unwrap().expose(),
        format!("Basic {basic}")
    );
    let form = form_of(&exchanges[0]);
    assert_eq!(form["grant_type"], "authorization_code");
    assert_eq!(form["code"], CODE);
    assert_eq!(form["code_verifier"], pending.code_verifier.expose());
    assert_eq!(form["redirect_uri"], REDIRECT_URI);
    assert_eq!(
        idp.requests_at("/userinfo")[0]
            .authorization
            .as_ref()
            .unwrap()
            .expose(),
        format!("Bearer {ACCESS_TOKEN}")
    );
    assert!(!format!("{exchanges:?}").contains(CODE));
}

#[tokio::test]
async fn userinfo_is_not_asked_when_the_gate_reads_no_groups() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;
    mount_token(
        &idp,
        token_body(&key.sign(&idp.id_claims(pending.nonce.expose()))),
    );
    let sign_in = provider
        .finish_sign_in_for(
            &callback(&pending, None),
            &pending,
            GroupsUse::NotNeeded,
            now(),
        )
        .await
        .unwrap();
    assert_eq!(sign_in.subject, SUBJECT);
    assert_eq!(sign_in.groups, GroupsClaim::Absent);
    assert_eq!(idp.requests_to("/userinfo"), 0);
}

#[tokio::test]
async fn client_secret_post_puts_the_credentials_in_the_body() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    let mut document = idp.discovery();
    document.as_object_mut().unwrap().insert(
        "token_endpoint_auth_methods_supported",
        json!(["client_secret_post"]),
    );
    idp.mount_discovery(document);
    idp.mount_jwks(&[&key]);
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;
    let claims = with_groups(idp.id_claims(pending.nonce.expose()), json!([]));
    idp.on(
        Method::Post,
        "/token",
        Reply::json(200, token_body(&key.sign(&claims))),
    );
    provider
        .finish_sign_in(&callback(&pending, None), &pending, now())
        .await
        .unwrap();
    let exchange = &idp.requests_at("/token")[0];
    let form = form_of(exchange);
    assert_eq!(form["client_id"], CLIENT_ID);
    assert_eq!(form["client_secret"], CLIENT_SECRET);
    assert!(exchange.authorization.is_none());
}

fn form_of(request: &OidcRequest) -> HashMap<String, String> {
    match &request.body {
        RequestBody::Form(form) => url::form_urlencoded::parse(form.expose().as_bytes())
            .into_owned()
            .collect(),
        RequestBody::None => panic!("a form was expected"),
    }
}

fn with_groups(mut claims: Value, groups: Value) -> Value {
    claims.as_object_mut().unwrap().insert("groups", groups);
    claims
}

#[tokio::test]
async fn an_empty_groups_claim_is_present_and_userinfo_is_not_asked() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    let sign_in = sign_in_with(&idp, &key, |c| {
        c.insert("groups", json!([]));
    })
    .await
    .unwrap();
    assert_eq!(
        sign_in.groups,
        GroupsClaim::Present {
            groups: vec![],
            skipped: 0
        }
    );
    assert!(!sign_in.used_userinfo);
    assert_eq!(idp.requests_to("/userinfo"), 0);
}

#[tokio::test]
async fn absent_groups_stay_absent_when_userinfo_lacks_them_too() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    mount_userinfo(&idp, json!({"sub": SUBJECT}));
    let sign_in = sign_in_with(&idp, &key, |_| {}).await.unwrap();
    assert_eq!(sign_in.groups, GroupsClaim::Absent);
    assert!(sign_in.used_userinfo);
}

#[tokio::test]
async fn malformed_groups_claims_are_reported_not_fatal() {
    let cases = [
        (
            json!("admins"),
            "weaver_groups",
            GroupsClaimProblem::SingleStringNotAllowed,
        ),
        (
            json!({"admins": true}),
            "groups",
            GroupsClaimProblem::NotAList,
        ),
        (
            json!(["admins", 3]),
            "groups",
            GroupsClaimProblem::EntryNotAString,
        ),
    ];
    for (value, claim, problem) in cases {
        let idp = Idp::start();
        let key = EcKey::new("k");
        idp.ready(&key);
        let mut settings = idp.settings();
        settings.groups_claim = GroupsClaimName::new(claim).unwrap();
        let provider = idp.provider_with(settings);
        let (_, pending) = started(&provider).await;
        let mut claims = idp.id_claims(pending.nonce.expose());
        claims.as_object_mut().unwrap().insert(claim, value);
        mount_token(&idp, token_body(&key.sign(&claims)));
        let sign_in = provider
            .finish_sign_in(&callback(&pending, None), &pending, now())
            .await
            .unwrap();
        assert_eq!(sign_in.groups, GroupsClaim::Malformed(problem));
        assert_eq!(idp.requests_to("/userinfo"), 0, "{claim}");
    }
}

#[tokio::test]
async fn unusable_group_entries_are_skipped_and_an_oversized_list_is_reported() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    let long = "x".repeat(513);
    let sign_in = sign_in_with(&idp, &key, |c| {
        c.insert("groups", json!(["admins", "", long]));
    })
    .await
    .unwrap();
    assert_eq!(
        sign_in.groups,
        GroupsClaim::Present {
            groups: vec!["admins".into()],
            skipped: 2
        }
    );

    let too_many: Vec<String> = (0..=weaver_server_oidc::claims::MAX_GROUPS)
        .map(|i| format!("g{i}"))
        .collect();
    let other = Idp::start();
    other.ready(&key);
    let sign_in = sign_in_with(&other, &key, |c| {
        c.insert("groups", json!(too_many));
    })
    .await
    .unwrap();
    assert_eq!(
        sign_in.groups,
        GroupsClaim::TooMany {
            count: weaver_server_oidc::claims::MAX_GROUPS + 1
        }
    );
    assert_eq!(other.requests_to("/userinfo"), 0);
}

#[tokio::test]
async fn userinfo_for_another_subject_is_refused() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    mount_userinfo(&idp, json!({"sub": "someone-else", "groups": ["admins"]}));
    assert_eq!(
        sign_in_with(&idp, &key, |_| {}).await.unwrap_err(),
        OidcError::UserInfoSubjectMismatch
    );
}

#[tokio::test]
async fn userinfo_without_sub_is_refused() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    mount_userinfo(&idp, json!({"groups": ["admins"]}));
    assert_eq!(
        sign_in_with(&idp, &key, |_| {}).await.unwrap_err(),
        OidcError::UserInfoSubjectMismatch
    );
}

#[tokio::test]
async fn a_signed_userinfo_answer_is_refused() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    idp.on(
        Method::Get,
        "/userinfo",
        Reply::raw(200, "a.b.c".into(), "application/jwt"),
    );
    assert_eq!(
        sign_in_with(&idp, &key, |_| {}).await.unwrap_err(),
        OidcError::UserInfoFormatUnsupported
    );
}

#[tokio::test]
async fn oversized_token_and_userinfo_answers_are_refused() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    idp.on(
        Method::Get,
        "/userinfo",
        Reply::text(200, " ".repeat(1024 * 1024 + 1)),
    );
    assert_eq!(
        sign_in_with(&idp, &key, |_| {}).await.unwrap_err(),
        OidcError::ResponseTooLarge {
            endpoint: Endpoint::UserInfo,
            limit: weaver_server_oidc::provider::USERINFO_LIMIT
        }
    );

    let other = Idp::start();
    other.ready(&key);
    other.on(
        Method::Post,
        "/token",
        Reply::text(200, " ".repeat(1024 * 1024 + 1)),
    );
    let provider = other.provider();
    let (_, pending) = started(&provider).await;
    assert_eq!(
        provider
            .finish_sign_in(&callback(&pending, None), &pending, now())
            .await
            .unwrap_err(),
        OidcError::ResponseTooLarge {
            endpoint: Endpoint::Token,
            limit: weaver_server_oidc::client::TOKEN_RESPONSE_LIMIT
        }
    );
}

#[tokio::test]
async fn the_iss_parameter_is_required_when_announced() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    let mut document = idp.discovery();
    document
        .as_object_mut()
        .unwrap()
        .insert("authorization_response_iss_parameter_supported", true);
    idp.mount_discovery(document);
    idp.mount_jwks(&[&key]);
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;

    assert_eq!(
        provider
            .finish_sign_in(&callback(&pending, None), &pending, now())
            .await
            .unwrap_err(),
        OidcError::IssuerParameterMissing
    );
    assert_eq!(
        provider
            .finish_sign_in(
                &callback(&pending, Some("https://evil.example.test/app/")),
                &pending,
                now()
            )
            .await
            .unwrap_err(),
        OidcError::IssuerParameterMismatch
    );
    // Nothing reached the token endpoint for either.
    assert_eq!(idp.requests_to("/token"), 0);

    let claims = with_groups(idp.id_claims(pending.nonce.expose()), json!([]));
    mount_token(&idp, token_body(&key.sign(&claims)));
    provider
        .finish_sign_in(&callback(&pending, Some(&idp.issuer)), &pending, now())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_mismatched_iss_parameter_is_refused_even_when_not_announced() {
    let idp = Idp::start();
    idp.ready(&EcKey::new("k"));
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;
    assert_eq!(
        provider
            .finish_sign_in(
                &callback(&pending, Some("https://evil.example.test/")),
                &pending,
                now()
            )
            .await
            .unwrap_err(),
        OidcError::IssuerParameterMismatch
    );
}

#[tokio::test]
async fn a_callback_from_another_sign_in_is_refused() {
    let idp = Idp::start();
    idp.ready(&EcKey::new("k"));
    let provider = idp.provider();
    let (_, first) = started(&provider).await;
    let (_, second) = started(&provider).await;
    assert_eq!(
        provider
            .finish_sign_in(&callback(&first, None), &second, now())
            .await
            .unwrap_err(),
        OidcError::StateMismatch
    );
}

#[tokio::test]
async fn the_nonce_of_another_sign_in_is_refused() {
    let idp = Idp::start();
    let key = EcKey::new("k");
    idp.ready(&key);
    let provider = idp.provider();
    let (_, first) = started(&provider).await;
    let (_, second) = started(&provider).await;
    // A token minted for the first sign-in, replayed into the second.
    mount_token(
        &idp,
        token_body(&key.sign(&idp.id_claims(first.nonce.expose()))),
    );
    assert_eq!(
        provider
            .finish_sign_in(&callback(&second, None), &second, now())
            .await
            .unwrap_err(),
        OidcError::NonceMismatch
    );
}

#[tokio::test]
async fn provider_refusals_keep_the_protocol_code() {
    let idp = Idp::start();
    idp.ready(&EcKey::new("k"));
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;
    let denied = vec![
        ("error".to_string(), "access_denied".to_string()),
        ("state".to_string(), pending.state.expose().to_string()),
    ];
    assert!(matches!(
        provider
            .finish_sign_in(&denied, &pending, now())
            .await
            .unwrap_err(),
        OidcError::AuthorizationRefused {
            code: ProviderErrorCode::AccessDenied,
            ..
        }
    ));

    idp.on(
        Method::Post,
        "/token",
        Reply::json(
            400,
            json!({"error": "invalid_grant", "error_description": "code was already used"}),
        ),
    );
    let error = provider
        .finish_sign_in(&callback(&pending, None), &pending, now())
        .await
        .unwrap_err();
    assert_eq!(
        error,
        OidcError::TokenRequestRefused {
            code: ProviderErrorCode::InvalidGrant,
            status: 400,
            description: Some("code was already used".into()),
        }
    );
    assert_eq!(error.reason().code(), "OAUTH_TOKEN_REQUEST_REFUSED");
    assert!(!format!("{error:?} {error}").contains(CLIENT_SECRET));
}

#[tokio::test]
async fn a_token_response_without_an_id_token_is_refused() {
    let idp = Idp::start();
    idp.ready(&EcKey::new("k"));
    mount_token(
        &idp,
        json!({"access_token": ACCESS_TOKEN, "token_type": "Bearer"}),
    );
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;
    assert_eq!(
        provider
            .finish_sign_in(&callback(&pending, None), &pending, now())
            .await
            .unwrap_err(),
        OidcError::TokenResponseInvalid
    );
}

#[tokio::test]
async fn token_endpoint_errors_without_a_protocol_body_are_http_status_errors() {
    let idp = Idp::start();
    idp.ready(&EcKey::new("k"));
    idp.on(Method::Post, "/token", Reply::text(500, "upstream broke"));
    let provider = idp.provider();
    let (_, pending) = started(&provider).await;
    assert_eq!(
        provider
            .finish_sign_in(&callback(&pending, None), &pending, now())
            .await
            .unwrap_err(),
        OidcError::ProviderHttpStatus {
            endpoint: Endpoint::Token,
            status: 500
        }
    );
}

#[test]
fn provider_debug_hides_the_client_secret() {
    let settings = weaver_server_oidc::ProviderSettings {
        issuer: "https://idp.example.test/".into(),
        client_id: CLIENT_ID.into(),
        client_secret: weaver_server_oidc::Secret::new(CLIENT_SECRET),
        extra_scopes: vec![],
        groups_claim: Default::default(),
    };
    assert!(!format!("{settings:?}").contains(CLIENT_SECRET));
    let provider = OidcProvider::new(settings).unwrap();
    assert!(!format!("{provider:?}").contains(CLIENT_SECRET));
}
