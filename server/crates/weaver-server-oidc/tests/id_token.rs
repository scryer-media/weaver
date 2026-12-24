// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod support;

use serde_json::{Value, json};
use support::*;
use weaver_server_oidc::error::TokenClaim;
use weaver_server_oidc::token::{IdTokenClaims, IdTokenExpectations};
use weaver_server_oidc::{Endpoint, OidcError, Secret};

const NONCE: &str = "nonce-value-0001";

async fn verify(provider: &TestProvider, token: &str) -> Result<IdTokenClaims, OidcError> {
    verify_at(provider, token, 0, None).await
}

async fn verify_at(
    provider: &TestProvider,
    token: &str,
    offset: i64,
    access_token: Option<&Secret>,
) -> Result<IdTokenClaims, OidcError> {
    let nonce = Secret::new(NONCE);
    provider
        .verify_id_token(
            token,
            &IdTokenExpectations {
                nonce: &nonce,
                access_token,
            },
            at(offset),
        )
        .await
}

async fn ready() -> (Idp, EcKey) {
    let idp = Idp::start();
    let key = EcKey::new("key-1");
    idp.ready(&key);
    (idp, key)
}

fn with(mut claims: Value, edit: impl FnOnce(&mut serde_json::Map<String, Value>)) -> Value {
    edit(claims.as_object_mut().unwrap());
    claims
}

#[tokio::test]
async fn a_valid_token_is_accepted() {
    let (idp, key) = ready().await;
    let provider = idp.provider();
    let claims = verify(&provider, &key.sign(&idp.id_claims(NONCE)))
        .await
        .unwrap();
    assert_eq!(claims.subject, SUBJECT);
    assert_eq!(claims.issuer, idp.issuer);
    assert_eq!(claims.audiences, vec![CLIENT_ID.to_string()]);
    // Debug names the claims but never prints their values.
    let debug = format!("{claims:?}");
    assert!(debug.contains("preferred_username"), "{debug}");
    for value in ["synthetic@example.test", "Synthetic Person", NONCE] {
        assert!(!debug.contains(value), "{debug}");
    }
}

#[tokio::test]
async fn each_claim_refusal_is_distinct() {
    let (idp, key) = ready().await;
    let provider = idp.provider();
    let base = idp.id_claims(NONCE);
    let n = now_secs();
    let cases: Vec<(&str, Value, OidcError)> = vec![
        (
            "wrong issuer",
            with(base.clone(), |c| {
                c.insert("iss".into(), "https://evil.example.test/app/".into());
            }),
            OidcError::TokenIssuerMismatch,
        ),
        (
            "issuer differing by a slash",
            with(base.clone(), |c| {
                c.insert("iss".into(), idp.issuer.trim_end_matches('/').into());
            }),
            OidcError::TokenIssuerMismatch,
        ),
        (
            "wrong audience",
            with(base.clone(), |c| {
                c.insert("aud".into(), "another-client".into());
            }),
            OidcError::TokenAudienceMismatch,
        ),
        (
            "audience of the wrong type",
            with(base.clone(), |c| {
                c.insert("aud".into(), json!([CLIENT_ID, 7]));
            }),
            OidcError::TokenClaimInvalid {
                claim: TokenClaim::Aud,
            },
        ),
        (
            "several audiences without azp",
            with(base.clone(), |c| {
                c.insert("aud".into(), json!([CLIENT_ID, "another-client"]));
            }),
            OidcError::TokenAzpMismatch,
        ),
        (
            "azp of another client",
            with(base.clone(), |c| {
                c.insert("azp".into(), "another-client".into());
            }),
            OidcError::TokenAzpMismatch,
        ),
        (
            "wrong nonce",
            with(base.clone(), |c| {
                c.insert("nonce".into(), "another-nonce".into());
            }),
            OidcError::NonceMismatch,
        ),
        (
            "missing nonce",
            with(base.clone(), |c| {
                c.remove("nonce");
            }),
            OidcError::TokenClaimMissing {
                claim: TokenClaim::Nonce,
            },
        ),
        (
            "expired",
            with(base.clone(), |c| {
                c.insert("exp".into(), (n - 61).into());
            }),
            OidcError::TokenExpired,
        ),
        (
            "issued in the future",
            with(base.clone(), |c| {
                c.insert("iat".into(), (n + 61).into());
            }),
            OidcError::TokenNotYetValid,
        ),
        (
            "not valid before a future time",
            with(base.clone(), |c| {
                c.insert("nbf".into(), (n + 61).into());
            }),
            OidcError::TokenNotYetValid,
        ),
        (
            "missing exp",
            with(base.clone(), |c| {
                c.remove("exp");
            }),
            OidcError::TokenClaimMissing {
                claim: TokenClaim::Exp,
            },
        ),
        (
            "missing iat",
            with(base.clone(), |c| {
                c.remove("iat");
            }),
            OidcError::TokenClaimMissing {
                claim: TokenClaim::Iat,
            },
        ),
        (
            "missing sub",
            with(base.clone(), |c| {
                c.remove("sub");
            }),
            OidcError::TokenClaimMissing {
                claim: TokenClaim::Sub,
            },
        ),
        (
            "overlong sub",
            with(base.clone(), |c| {
                c.insert("sub".into(), "s".repeat(256).into());
            }),
            OidcError::TokenClaimInvalid {
                claim: TokenClaim::Sub,
            },
        ),
        (
            "exp as a string",
            with(base.clone(), |c| {
                c.insert("exp".into(), "9999999999".into());
            }),
            OidcError::TokenClaimInvalid {
                claim: TokenClaim::Exp,
            },
        ),
    ];
    for (name, claims, expected) in cases {
        assert_eq!(
            verify(&provider, &key.sign(&claims)).await.unwrap_err(),
            expected,
            "{name}"
        );
    }
}

#[tokio::test]
async fn clock_skew_is_small_and_symmetric() {
    let (idp, key) = ready().await;
    let provider = idp.provider();
    let n = now_secs();
    let claims = with(idp.id_claims(NONCE), |c| {
        c.insert("exp".into(), (n - 59).into());
        c.insert("iat".into(), (n + 59).into());
        c.insert("nbf".into(), (n + 59).into());
    });
    verify(&provider, &key.sign(&claims)).await.unwrap();
    // One second later the same token is expired.
    assert_eq!(
        verify_at(&provider, &key.sign(&claims), 1, None)
            .await
            .unwrap_err(),
        OidcError::TokenExpired
    );
}

#[tokio::test]
async fn several_audiences_with_this_client_as_azp_are_accepted() {
    let (idp, key) = ready().await;
    let claims = with(idp.id_claims(NONCE), |c| {
        c.insert("aud".into(), json!([CLIENT_ID, "another-client"]));
        c.insert("azp".into(), CLIENT_ID.into());
    });
    verify(&idp.provider(), &key.sign(&claims)).await.unwrap();
}

#[tokio::test]
async fn a_signature_from_another_key_under_the_same_kid_is_refused() {
    let (idp, _key) = ready().await;
    let impostor = EcKey::new("key-1");
    assert_eq!(
        verify(&idp.provider(), &impostor.sign(&idp.id_claims(NONCE)))
            .await
            .unwrap_err(),
        OidcError::TokenSignatureInvalid
    );
}

#[tokio::test]
async fn a_tampered_payload_is_refused() {
    let (idp, key) = ready().await;
    let token = key.sign(&idp.id_claims(NONCE));
    let mut parts: Vec<String> = token.split('.').map(str::to_string).collect();
    parts[1] = b64(with(idp.id_claims(NONCE), |c| {
        c.insert("sub".into(), "someone-else".into());
    })
    .to_string()
    .as_bytes());
    assert_eq!(
        verify(&idp.provider(), &parts.join(".")).await.unwrap_err(),
        OidcError::TokenSignatureInvalid
    );
}

#[tokio::test]
async fn alg_none_is_refused() {
    let (idp, _key) = ready().await;
    let token = jws(
        &json!({"alg": "none", "kid": "key-1"}),
        &idp.id_claims(NONCE),
        |_| b"x".to_vec(),
    );
    assert_eq!(
        verify(&idp.provider(), &token).await.unwrap_err(),
        OidcError::TokenAlgorithmRejected
    );
    // An unsigned token in its usual form, with an empty signature.
    let unsigned = format!(
        "{}.{}.",
        b64(json!({"alg": "none"}).to_string().as_bytes()),
        b64(idp.id_claims(NONCE).to_string().as_bytes())
    );
    assert_eq!(
        verify(&idp.provider(), &unsigned).await.unwrap_err(),
        OidcError::TokenMalformed
    );
}

#[tokio::test]
async fn hmac_keyed_with_the_client_secret_is_refused() {
    // Even a provider that announces HS256 does not get it.
    let idp = Idp::start();
    let key = EcKey::new("key-1");
    let mut document = idp.discovery();
    document["id_token_signing_alg_values_supported"] = json!(["HS256", "ES256"]);
    idp.mount_discovery(document);
    idp.mount_jwks(&[&key]);
    let claims = idp.id_claims(NONCE);
    for (header, secret) in [
        (
            json!({"alg": "HS256", "kid": "key-1"}),
            CLIENT_SECRET.as_bytes().to_vec(),
        ),
        (json!({"alg": "HS256"}), CLIENT_SECRET.as_bytes().to_vec()),
        // Keyed with the public key's bytes, the classic confusion.
        (
            json!({"alg": "HS256", "kid": "key-1"}),
            key.jwk().to_string().into_bytes(),
        ),
    ] {
        let token = jws(&header, &claims, |input| hs256(&secret, input));
        assert_eq!(
            verify(&idp.provider(), &token).await.unwrap_err(),
            OidcError::TokenAlgorithmRejected
        );
    }
}

#[tokio::test]
async fn an_algorithm_the_provider_does_not_announce_is_refused() {
    let idp = Idp::start();
    let key = EcKey::new("key-1");
    let mut document = idp.discovery();
    document["id_token_signing_alg_values_supported"] = json!(["RS256"]);
    idp.mount_discovery(document);
    idp.mount_jwks(&[&key]);
    assert_eq!(
        verify(&idp.provider(), &key.sign(&idp.id_claims(NONCE)))
            .await
            .unwrap_err(),
        OidcError::TokenAlgorithmRejected
    );
}

#[tokio::test]
async fn header_rules_typ_and_crit() {
    let (idp, key) = ready().await;
    let provider = idp.provider();
    let claims = idp.id_claims(NONCE);
    let logout_typed = key.sign_with_header(
        &json!({"alg": "ES256", "kid": "key-1", "typ": "logout+jwt"}),
        &claims,
    );
    assert_eq!(
        verify(&provider, &logout_typed).await.unwrap_err(),
        OidcError::TokenTypeRejected
    );
    let critical = key.sign_with_header(
        &json!({"alg": "ES256", "kid": "key-1", "crit": ["b64"], "b64": false}),
        &claims,
    );
    assert_eq!(
        verify(&provider, &critical).await.unwrap_err(),
        OidcError::TokenHeaderUnsupported
    );
    for typ in ["at+jwt", "JOSE", "application/jwt", "secevent+jwt", ""] {
        let typed = key.sign_with_header(
            &json!({"alg": "ES256", "kid": "key-1", "typ": typ}),
            &claims,
        );
        assert_eq!(
            verify(&provider, &typed).await.unwrap_err(),
            OidcError::TokenTypeRejected,
            "{typ}"
        );
    }
    let lower = key.sign_with_header(
        &json!({"alg": "ES256", "kid": "key-1", "typ": "jwt"}),
        &claims,
    );
    verify(&provider, &lower).await.unwrap();
    let untyped = key.sign_with_header(&json!({"alg": "ES256", "kid": "key-1"}), &claims);
    verify(&provider, &untyped).await.unwrap();
}

#[tokio::test]
async fn at_hash_is_checked_when_present() {
    let (idp, key) = ready().await;
    let provider = idp.provider();
    let access = Secret::new("access-token-0001");
    let good = with(idp.id_claims(NONCE), |c| {
        c.insert("at_hash".into(), at_hash("access-token-0001").into());
    });
    verify_at(&provider, &key.sign(&good), 0, Some(&access))
        .await
        .unwrap();
    let bad = with(idp.id_claims(NONCE), |c| {
        c.insert("at_hash".into(), at_hash("another-access-token").into());
    });
    assert_eq!(
        verify_at(&provider, &key.sign(&bad), 0, Some(&access))
            .await
            .unwrap_err(),
        OidcError::AtHashMismatch
    );
    // Absent at_hash is allowed in the code flow.
    verify_at(
        &provider,
        &key.sign(&idp.id_claims(NONCE)),
        0,
        Some(&access),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn an_unknown_kid_refreshes_the_keys_once_and_finds_a_rotated_key() {
    let idp = Idp::start();
    let old = EcKey::new("old");
    let new = EcKey::new("new");
    idp.mount_discovery(idp.discovery());
    idp.once(Method::Get, "/jwks", Reply::json(200, Idp::jwks(&[&old])));
    idp.on(
        Method::Get,
        "/jwks",
        Reply::json(200, Idp::jwks(&[&old, &new])),
    );
    let provider = idp.provider();

    verify(&provider, &old.sign(&idp.id_claims(NONCE)))
        .await
        .unwrap();
    assert_eq!(idp.requests_to("/jwks"), 1);
    // The provider rotated: a token under the new kid triggers one refresh.
    verify_at(&provider, &new.sign(&idp.id_claims(NONCE)), 61, None)
        .await
        .unwrap();
    assert_eq!(idp.requests_to("/jwks"), 2);
    // Known keys need no fetch.
    verify_at(&provider, &new.sign(&idp.id_claims(NONCE)), 62, None)
        .await
        .unwrap();
    assert_eq!(idp.requests_to("/jwks"), 2);
}

#[tokio::test]
async fn unknown_kids_refresh_at_a_limited_rate() {
    let (idp, key) = ready().await;
    let provider = idp.provider();
    verify(&provider, &key.sign(&idp.id_claims(NONCE)))
        .await
        .unwrap();
    assert_eq!(idp.requests_to("/jwks"), 1);

    let stranger = EcKey::new("never-published");
    let bad = stranger.sign(&idp.id_claims(NONCE));
    // The set was fetched at this very second: no refresh yet.
    assert_eq!(
        verify(&provider, &bad).await.unwrap_err(),
        OidcError::KeyUnknown
    );
    assert_eq!(idp.requests_to("/jwks"), 1);
    // Once the interval has passed, one refresh; then quiet again.
    assert_eq!(
        verify_at(&provider, &bad, 60, None).await.unwrap_err(),
        OidcError::KeyUnknown
    );
    assert_eq!(idp.requests_to("/jwks"), 2);
    for offset in 61..80 {
        assert_eq!(
            verify_at(&provider, &bad, offset, None).await.unwrap_err(),
            OidcError::KeyUnknown
        );
    }
    assert_eq!(idp.requests_to("/jwks"), 2);
}

#[tokio::test]
async fn a_token_without_kid_needs_a_single_matching_key() {
    let idp = Idp::start();
    let a = EcKey::new("a");
    let b = EcKey::new("b");
    idp.mount_discovery(idp.discovery());
    idp.mount_jwks(&[&a, &b]);
    let token = a.sign_with_header(&json!({"alg": "ES256"}), &idp.id_claims(NONCE));
    assert_eq!(
        verify(&idp.provider(), &token).await.unwrap_err(),
        OidcError::KeyUnknown
    );

    let single = Idp::start();
    single.ready(&a);
    let token = a.sign_with_header(&json!({"alg": "ES256"}), &single.id_claims(NONCE));
    verify(&single.provider(), &token).await.unwrap();
}

#[tokio::test]
async fn an_oversized_key_set_is_refused() {
    let idp = Idp::start();
    idp.mount_discovery(idp.discovery());
    idp.on(
        Method::Get,
        "/jwks",
        Reply::text(200, " ".repeat(300 * 1024)),
    );
    let key = EcKey::new("k");
    assert_eq!(
        verify(&idp.provider(), &key.sign(&idp.id_claims(NONCE)))
            .await
            .unwrap_err(),
        OidcError::ResponseTooLarge {
            endpoint: Endpoint::Jwks,
            limit: 256 * 1024
        }
    );
}

#[tokio::test]
async fn repeated_header_or_claim_members_are_refused() {
    let (idp, key) = ready().await;
    let provider = idp.provider();
    let claims = idp.id_claims(NONCE).to_string();
    let header = r#"{"alg":"ES256","kid":"key-1","kid":"key-1"}"#;
    let token = jws_raw(header, &claims, |input| key.raw_sign(input));
    assert_eq!(
        verify(&provider, &token).await.unwrap_err(),
        OidcError::TokenMalformed
    );
    // A second sub after the first: a lenient reader would take the last.
    let repeated = format!(
        "{},\"sub\":\"someone-else\"}}",
        claims.trim_end_matches('}')
    );
    let token = jws_raw(r#"{"alg":"ES256","kid":"key-1"}"#, &repeated, |input| {
        key.raw_sign(input)
    });
    assert_eq!(
        verify(&provider, &token).await.unwrap_err(),
        OidcError::TokenMalformed
    );
    // The same text without the repeat verifies.
    let token = jws_raw(r#"{"alg":"ES256","kid":"key-1"}"#, &claims, |input| {
        key.raw_sign(input)
    });
    verify(&provider, &token).await.unwrap();
}

#[tokio::test]
async fn an_empty_expected_nonce_matches_nothing() {
    let (idp, key) = ready().await;
    let empty = Secret::new("");
    let token = key.sign(&idp.id_claims(""));
    assert_eq!(
        idp.provider()
            .verify_id_token(
                &token,
                &IdTokenExpectations {
                    nonce: &empty,
                    access_token: None,
                },
                now(),
            )
            .await
            .unwrap_err(),
        OidcError::NonceMismatch
    );
}

#[tokio::test]
async fn an_at_hash_that_is_not_a_string_is_refused() {
    let (idp, key) = ready().await;
    let access = Secret::new("access-token-0001");
    for value in [json!(7), json!(null), json!(["x"])] {
        let claims = with(idp.id_claims(NONCE), |c| {
            c.insert("at_hash".into(), value);
        });
        assert_eq!(
            verify_at(&idp.provider(), &key.sign(&claims), 0, Some(&access))
                .await
                .unwrap_err(),
            OidcError::TokenClaimInvalid {
                claim: TokenClaim::AtHash
            }
        );
    }
}
