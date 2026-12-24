// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod support;

use aws_lc_rs::encoding::AsDer as _;
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{self, EcdsaKeyPair, Ed25519KeyPair, KeyPair as _};
use base64::Engine as _;
use support::*;
use weaver_json::{Value, json};
use weaver_server_oidc::OidcError;
use weaver_server_oidc::Secret;
use weaver_server_oidc::token::{IdTokenClaims, IdTokenExpectations};

const NONCE: &str = "nonce-value-0001";

// A provider announcing every allowed algorithm, publishing `keys`.
fn provider_with(keys: Vec<Value>) -> Idp {
    let idp = Idp::start();
    let mut document = idp.discovery();
    document.as_object_mut().unwrap().insert(
        "id_token_signing_alg_values_supported",
        json!(["RS256", "PS256", "ES256", "ES384", "EdDSA"]),
    );
    idp.mount_discovery(document);
    idp.on(
        Method::Get,
        "/jwks",
        Reply::json(200, json!({ "keys": keys })),
    );
    idp
}

async fn verify(idp: &Idp, token: &str) -> Result<IdTokenClaims, OidcError> {
    let nonce = Secret::new(NONCE);
    idp.provider()
        .verify_id_token(
            token,
            &IdTokenExpectations {
                nonce: &nonce,
                access_token: None,
            },
            now(),
        )
        .await
}

fn rsa_jwk(pair: &aws_lc_rs::rsa::KeyPair, kid: &str, alg: Option<&str>) -> Value {
    let public = pair.public_key();
    let mut jwk = json!({
        "kty": "RSA", "use": "sig", "kid": kid,
        "n": b64(public.modulus().big_endian_without_leading_zero()),
        "e": b64(public.exponent().big_endian_without_leading_zero()),
    });
    if let Some(alg) = alg {
        jwk.as_object_mut().unwrap().insert("alg", alg);
    }
    jwk
}

fn pss_token(pair: &aws_lc_rs::rsa::KeyPair, kid: &str, claims: &Value) -> String {
    jws(&json!({"alg": "PS256", "kid": kid}), claims, |input| {
        let mut signature = vec![0; pair.public_modulus_len()];
        pair.sign(
            &signature::RSA_PSS_SHA256,
            &SystemRandom::new(),
            input,
            &mut signature,
        )
        .unwrap();
        signature
    })
}

#[tokio::test]
async fn a_key_bound_to_rs256_does_not_verify_ps256() {
    let pair = aws_lc_rs::rsa::KeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).unwrap();

    let bound = provider_with(vec![rsa_jwk(&pair, "rsa-1", Some("RS256"))]);
    let token = pss_token(&pair, "rsa-1", &bound.id_claims(NONCE));
    assert_eq!(
        verify(&bound, &token).await.unwrap_err(),
        OidcError::KeyUnknown
    );

    // The same key without an alg binding verifies the same kind of token.
    let unbound = provider_with(vec![rsa_jwk(&pair, "rsa-1", None)]);
    let token = pss_token(&pair, "rsa-1", &unbound.id_claims(NONCE));
    verify(&unbound, &token).await.unwrap();
}

// RFC 8725 section 2.1: a public key taken for an HMAC secret would let anyone
// who has read the provider's keys sign tokens.
#[tokio::test]
async fn hmac_keyed_with_the_providers_rsa_public_key_is_refused() {
    let pair = aws_lc_rs::rsa::KeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).unwrap();
    let spki: aws_lc_rs::encoding::PublicKeyX509Der = pair.public_key().as_der().unwrap();
    let pkcs1 = pair.public_key().as_ref();
    let pem = |label: &str, der: &[u8]| {
        let text = base64::engine::general_purpose::STANDARD.encode(der);
        let lines: Vec<&str> = text
            .as_bytes()
            .chunks(64)
            .map(|line| std::str::from_utf8(line).unwrap())
            .collect();
        format!(
            "-----BEGIN {label}-----\n{}\n-----END {label}-----\n",
            lines.join("\n")
        )
        .into_bytes()
    };

    let idp = Idp::start();
    let mut document = idp.discovery();
    document.as_object_mut().unwrap().insert(
        "id_token_signing_alg_values_supported",
        json!(["RS256", "HS256"]),
    );
    idp.mount_discovery(document);
    idp.on(
        Method::Get,
        "/jwks",
        Reply::json(200, json!({ "keys": [rsa_jwk(&pair, "rsa-1", None)] })),
    );
    let claims = idp.id_claims(NONCE);
    let spki_pem = pem("PUBLIC KEY", spki.as_ref());
    for secret in [
        spki.as_ref().to_vec(),
        pkcs1.to_vec(),
        spki_pem.trim_ascii_end().to_vec(),
        spki_pem,
        pem("RSA PUBLIC KEY", pkcs1),
    ] {
        for header in [
            json!({"alg": "HS256", "kid": "rsa-1"}),
            json!({"alg": "HS256"}),
        ] {
            let token = jws(&header, &claims, |input| hs256(&secret, input));
            assert_eq!(
                verify(&idp, &token).await.unwrap_err(),
                OidcError::TokenAlgorithmRejected
            );
        }
    }
    // Refused by the header alone: the provider's keys were never asked for.
    assert_eq!(idp.requests_to("/jwks"), 0);

    // The same key pair, used as the provider would, verifies.
    let token = jws(&json!({"alg": "RS256", "kid": "rsa-1"}), &claims, |input| {
        let mut signature = vec![0; pair.public_modulus_len()];
        pair.sign(
            &signature::RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            input,
            &mut signature,
        )
        .unwrap();
        signature
    });
    verify(&idp, &token).await.unwrap();
}

#[tokio::test]
async fn an_es384_token_verifies() {
    let pair = EcdsaKeyPair::generate(&signature::ECDSA_P384_SHA384_FIXED_SIGNING).unwrap();
    let point = pair.public_key().as_ref();
    assert_eq!(point.len(), 97);
    let idp = provider_with(vec![json!({
        "kty": "EC", "crv": "P-384", "use": "sig", "alg": "ES384", "kid": "p384",
        "x": b64(&point[1..49]), "y": b64(&point[49..97]),
    })]);
    let claims = idp.id_claims(NONCE);
    let token = jws(&json!({"alg": "ES384", "kid": "p384"}), &claims, |input| {
        pair.sign(&SystemRandom::new(), input)
            .unwrap()
            .as_ref()
            .to_vec()
    });
    verify(&idp, &token).await.unwrap();
    // Labelled ES256, the same signature is not accepted.
    let relabelled = jws(&json!({"alg": "ES256", "kid": "p384"}), &claims, |input| {
        pair.sign(&SystemRandom::new(), input)
            .unwrap()
            .as_ref()
            .to_vec()
    });
    assert_eq!(
        verify(&idp, &relabelled).await.unwrap_err(),
        OidcError::KeyUnknown
    );
}

#[tokio::test]
async fn an_eddsa_token_verifies() {
    let pair = Ed25519KeyPair::generate().unwrap();
    let idp = provider_with(vec![json!({
        "kty": "OKP", "crv": "Ed25519", "use": "sig", "alg": "EdDSA", "kid": "ed",
        "x": b64(pair.public_key().as_ref()),
    })]);
    let claims = idp.id_claims(NONCE);
    let token = jws(&json!({"alg": "EdDSA", "kid": "ed"}), &claims, |input| {
        pair.sign(input).as_ref().to_vec()
    });
    verify(&idp, &token).await.unwrap();
    let other = Ed25519KeyPair::generate().unwrap();
    let forged = jws(&json!({"alg": "EdDSA", "kid": "ed"}), &claims, |input| {
        other.sign(input).as_ref().to_vec()
    });
    assert_eq!(
        verify(&idp, &forged).await.unwrap_err(),
        OidcError::TokenSignatureInvalid
    );
}
