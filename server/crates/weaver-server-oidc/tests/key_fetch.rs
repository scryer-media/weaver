// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod support;

use std::sync::Arc;

use support::*;
use tokio::sync::oneshot;
use weaver_server_oidc::token::{IdTokenClaims, IdTokenExpectations};
use weaver_server_oidc::{Endpoint, OidcError, Secret};

const NONCE: &str = "nonce-value-0001";

async fn verify(
    provider: &TestProvider,
    key: &EcKey,
    idp: &Idp,
    offset: i64,
) -> Result<IdTokenClaims, OidcError> {
    let token = key.sign(&shifted(idp.id_claims(NONCE), offset));
    let nonce = Secret::new(NONCE);
    provider
        .verify_id_token(
            &token,
            &IdTokenExpectations {
                nonce: &nonce,
                access_token: None,
            },
            at(offset),
        )
        .await
}

fn mount_keys_once(idp: &Idp, keys: &[&EcKey]) {
    idp.once(Method::Get, "/jwks", Reply::json(200, Idp::jwks(keys)));
}

fn mount_keys_failing(idp: &Idp) {
    idp.on(Method::Get, "/jwks", Reply::text(503, ""));
}

#[tokio::test]
async fn a_failed_key_fetch_is_not_stored_and_holds_off_the_next_one() {
    let idp = Idp::start();
    let key = EcKey::new("k1");
    idp.mount_discovery(idp.discovery());
    idp.once(Method::Get, "/jwks", Reply::text(503, ""));
    idp.mount_jwks(&[&key]);
    let provider = idp.provider();

    assert_eq!(
        verify(&provider, &key, &idp, 0).await.unwrap_err(),
        OidcError::ProviderHttpStatus {
            endpoint: Endpoint::Jwks,
            status: 503
        }
    );
    assert_eq!(
        verify(&provider, &key, &idp, 4).await.unwrap_err(),
        OidcError::ProviderUnavailable {
            endpoint: Endpoint::Jwks
        }
    );
    assert_eq!(idp.requests_to("/jwks"), 1);
    // The wait is a retry limit, not a stored result.
    verify(&provider, &key, &idp, 5).await.unwrap();
    assert_eq!(idp.requests_to("/jwks"), 2);
}

#[tokio::test]
async fn held_keys_keep_verifying_through_an_outage_for_a_day() {
    let idp = Idp::start();
    let key = EcKey::new("k1");
    idp.mount_discovery(idp.discovery());
    mount_keys_once(&idp, &[&key]);
    mount_keys_failing(&idp);
    let provider = idp.provider();

    verify(&provider, &key, &idp, 0).await.unwrap();
    assert_eq!(idp.requests_to("/jwks"), 1);
    // Past its lifetime the set is refetched; the failure leaves it in use.
    verify(&provider, &key, &idp, 3600).await.unwrap();
    assert_eq!(idp.requests_to("/jwks"), 2);
    // Inside the wait no request is made, and the held keys still answer.
    verify(&provider, &key, &idp, 3604).await.unwrap();
    assert_eq!(idp.requests_to("/jwks"), 2);
    verify(&provider, &key, &idp, 3605).await.unwrap();
    assert_eq!(idp.requests_to("/jwks"), 3);
    // A day after the fetch the held set is no longer trusted.
    verify(&provider, &key, &idp, 86_399).await.unwrap();
    assert_eq!(idp.requests_to("/jwks"), 4);
    assert_eq!(
        verify(&provider, &key, &idp, 86_400).await.unwrap_err(),
        OidcError::ProviderUnavailable {
            endpoint: Endpoint::Jwks
        }
    );
    assert_eq!(
        verify(&provider, &key, &idp, 86_404).await.unwrap_err(),
        OidcError::ProviderHttpStatus {
            endpoint: Endpoint::Jwks,
            status: 503
        }
    );
    assert_eq!(idp.requests_to("/jwks"), 5);
}

#[tokio::test]
async fn an_unknown_key_during_the_wait_makes_no_request() {
    let idp = Idp::start();
    let key = EcKey::new("k1");
    let rotated = EcKey::new("k2");
    idp.mount_discovery(idp.discovery());
    mount_keys_once(&idp, &[&key]);
    mount_keys_failing(&idp);
    let provider = idp.provider();

    verify(&provider, &key, &idp, 0).await.unwrap();
    assert_eq!(
        verify(&provider, &rotated, &idp, 60).await.unwrap_err(),
        OidcError::ProviderHttpStatus {
            endpoint: Endpoint::Jwks,
            status: 503
        }
    );
    assert_eq!(idp.requests_to("/jwks"), 2);
    // The held key still verifies; the unknown one is not fetched for.
    verify(&provider, &key, &idp, 61).await.unwrap();
    assert_eq!(
        verify(&provider, &rotated, &idp, 64).await.unwrap_err(),
        OidcError::KeyUnknown
    );
    assert_eq!(idp.requests_to("/jwks"), 2);
}

#[tokio::test]
async fn a_cancelled_key_fetch_does_not_hold_off_the_next_refresh() {
    let idp = Idp::start();
    let old = EcKey::new("old");
    let new = EcKey::new("new");
    idp.mount_discovery(idp.discovery());
    mount_keys_once(&idp, &[&old]);
    let (arrived_tx, arrived) = oneshot::channel();
    idp.once(Method::Get, "/jwks", Reply::Hang(arrived_tx));
    mount_keys_once(&idp, &[&old, &new]);
    let provider = Arc::new(idp.provider());

    verify(&provider, &old, &idp, 0).await.unwrap();
    // A token under a new kid starts a refresh, which is then dropped.
    let token = new.sign(&shifted(idp.id_claims(NONCE), 60));
    let pending = {
        let provider = Arc::clone(&provider);
        tokio::spawn(async move {
            let nonce = Secret::new(NONCE);
            provider
                .verify_id_token(
                    &token,
                    &IdTokenExpectations {
                        nonce: &nonce,
                        access_token: None,
                    },
                    at(60),
                )
                .await
        })
    };
    arrived.await.unwrap();
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());

    // One second later the dropped attempt does not count against the
    // refresh interval.
    verify(&provider, &new, &idp, 61).await.unwrap();
    assert_eq!(idp.requests_to("/jwks"), 3);
}

#[tokio::test]
async fn every_key_under_a_shared_kid_is_tried() {
    let idp = Idp::start();
    let first = EcKey::new("shared");
    let second = EcKey::new("shared");
    idp.mount_discovery(idp.discovery());
    idp.mount_jwks(&[&first, &second]);
    let provider = idp.provider();
    verify(&provider, &first, &idp, 0).await.unwrap();
    verify(&provider, &second, &idp, 0).await.unwrap();
    let stranger = EcKey::new("shared");
    assert_eq!(
        verify(&provider, &stranger, &idp, 0).await.unwrap_err(),
        OidcError::TokenSignatureInvalid
    );
}

#[tokio::test]
async fn logout_tokens_during_a_discovery_outage_make_no_request() {
    let idp = Idp::start();
    idp.on(
        Method::Get,
        "/app/.well-known/openid-configuration",
        Reply::text(503, ""),
    );
    let provider = idp.provider();
    let token = "a.b.c".to_string();
    assert!(matches!(
        provider
            .verify_logout_token(&token, now())
            .await
            .unwrap_err(),
        OidcError::ProviderHttpStatus { .. }
    ));
    for offset in 1..5 {
        assert_eq!(
            provider
                .verify_logout_token(&token, at(offset))
                .await
                .unwrap_err(),
            OidcError::ProviderUnavailable {
                endpoint: Endpoint::Discovery
            }
        );
    }
    assert_eq!(idp.requests_to("/app/.well-known/openid-configuration"), 1);
}
