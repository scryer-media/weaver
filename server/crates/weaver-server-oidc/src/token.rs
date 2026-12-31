// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Signed JWT checks for ID tokens (OpenID Connect Core 1.0 section 3.1.3.7)
// and logout tokens (Back-Channel Logout 1.0 section 2.6), following
// RFC 8725.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::DecodingKey;

use crate::error::{OidcError, TokenClaim};
use crate::keys::SigningAlgorithm;
use crate::secret::Secret;

pub(crate) type Object = weaver_json::Map;

// The clock difference allowed between Weaver and the provider, in seconds.
pub const CLOCK_SKEW_SECS: i64 = 60;
// The longest token accepted, in bytes.
pub const MAX_TOKEN_LEN: usize = 1024 * 1024;
// The longest `sub` accepted (OpenID Connect Core 1.0 section 2).
const MAX_SUBJECT_LEN: usize = 255;
// The longest `sid` or `jti` accepted.
const MAX_IDENTIFIER_LEN: usize = 512;

// The parts of a JWS header this client reads.
#[derive(Debug)]
pub(crate) struct Header {
    pub alg: SigningAlgorithm,
    pub kid: Option<String>,
    pub typ: Option<String>,
}

// Reads and checks a compact JWS header before any key is looked up: three
// segments, an allowed asymmetric algorithm the provider also uses, and no
// critical extensions.
pub(crate) fn read_header(token: &str, allowed: &[SigningAlgorithm]) -> Result<Header, OidcError> {
    if token.is_empty() || token.len() > MAX_TOKEN_LEN {
        return Err(OidcError::TokenMalformed);
    }
    let segments: Vec<&str> = token.split('.').collect();
    if segments.len() != 3 || segments.iter().any(|segment| segment.is_empty()) {
        return Err(OidcError::TokenMalformed);
    }
    let raw = URL_SAFE_NO_PAD
        .decode(segments[0])
        .map_err(|_| OidcError::TokenMalformed)?;
    let header = parse_strict_object(&raw).ok_or(OidcError::TokenMalformed)?;
    let Some(alg) = header.get("alg").and_then(weaver_json::Value::as_str) else {
        return Err(OidcError::TokenMalformed);
    };
    let alg = SigningAlgorithm::from_protocol(alg)
        .filter(|alg| allowed.contains(alg))
        .ok_or(OidcError::TokenAlgorithmRejected)?;
    if header.contains_key("crit") {
        return Err(OidcError::TokenHeaderUnsupported);
    }
    let optional_text = |name: &str| match header.get(name) {
        None => Ok(None),
        Some(weaver_json::Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(OidcError::TokenMalformed),
    };
    Ok(Header {
        alg,
        kid: optional_text("kid")?,
        typ: optional_text("typ")?,
    })
}

// Verifies the signature with the first of `keys` that accepts it and
// returns the claims. Every claim check is done by the caller, against a
// clock it passes in.
pub(crate) fn verify_signature(
    token: &str,
    keys: &[DecodingKey],
    alg: SigningAlgorithm,
) -> Result<Object, OidcError> {
    let (message, signature) = token.rsplit_once('.').ok_or(OidcError::TokenMalformed)?;
    let (header, payload) = message.split_once('.').ok_or(OidcError::TokenMalformed)?;
    check_header_members(header)?;
    let mut outcome = Err(OidcError::KeyUnknown);
    for key in keys {
        outcome = match jsonwebtoken::crypto::verify(signature, message.as_bytes(), key, alg.jwt())
        {
            Ok(true) => Ok(()),
            Ok(false) => Err(OidcError::TokenSignatureInvalid),
            Err(error) => {
                use jsonwebtoken::errors::ErrorKind;
                match error.kind() {
                    ErrorKind::Base64(_) => Err(OidcError::TokenMalformed),
                    ErrorKind::InvalidAlgorithm => Err(OidcError::TokenAlgorithmRejected),
                    _ => Err(OidcError::TokenSignatureInvalid),
                }
            }
        };
        if !matches!(outcome, Err(OidcError::TokenSignatureInvalid)) {
            break;
        }
    }
    outcome?;
    let payload = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| OidcError::TokenMalformed)?;
    parse_strict_object(&payload).ok_or(OidcError::TokenMalformed)
}

// Every registered header member has the type its specification gives it,
// and the payload is encoded: `b64` is absent or true (RFC 7797).
fn check_header_members(encoded: &str) -> Result<(), OidcError> {
    let raw = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| OidcError::TokenMalformed)?;
    let members: jsonwebtoken::Header =
        weaver_json::from_slice(&raw).map_err(|_| OidcError::TokenMalformed)?;
    match members.extras.get::<bool>("b64") {
        Ok(None | Some(true)) => Ok(()),
        Ok(Some(false)) | Err(_) => Err(OidcError::TokenMalformed),
    }
}

// Parses a JSON object, refusing one that repeats a member name, so a
// header or claim cannot be read one way here and another way elsewhere.
pub(crate) fn parse_strict_object(bytes: &[u8]) -> Option<Object> {
    weaver_json::from_slice::<StrictObject>(bytes)
        .ok()
        .map(|object| object.0)
}

struct StrictObject(Object);

impl<'de> serde::Deserialize<'de> for StrictObject {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor;

        impl<'de> serde::de::Visitor<'de> for ObjectVisitor {
            type Value = StrictObject;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object without repeated member names")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<StrictObject, A::Error> {
                let mut object = Object::new();
                while let Some(name) = map.next_key::<String>()? {
                    if object.contains_key(&name) {
                        return Err(serde::de::Error::custom("repeated member name"));
                    }
                    let value: weaver_json::Value = map.next_value()?;
                    object.insert(name, value);
                }
                Ok(StrictObject(object))
            }
        }

        deserializer.deserialize_map(ObjectVisitor)
    }
}

// The registered claims both token kinds carry, checked.
#[derive(Debug, Clone)]
pub(crate) struct Registered {
    pub issuer: String,
    pub audiences: Vec<String>,
    pub expires_at: i64,
    pub issued_at: i64,
}

// `iss` is exactly the provider's issuer, `aud` names this client, `exp`
// and `iat` are present, and `exp`, `iat` and `nbf` hold at `now` within
// `CLOCK_SKEW_SECS`.
pub(crate) fn check_registered(
    claims: &Object,
    issuer: &str,
    client_id: &str,
    now: i64,
) -> Result<Registered, OidcError> {
    let iss = required_text(claims, TokenClaim::Iss)?;
    if iss != issuer {
        return Err(OidcError::TokenIssuerMismatch);
    }
    let audiences = match claims.get("aud") {
        None => {
            return Err(OidcError::TokenClaimMissing {
                claim: TokenClaim::Aud,
            });
        }
        Some(weaver_json::Value::String(aud)) => vec![aud.clone()],
        Some(weaver_json::Value::Array(items)) => items
            .iter()
            .map(|item| item.as_str().map(str::to_string))
            .collect::<Option<Vec<_>>>()
            .ok_or(OidcError::TokenClaimInvalid {
                claim: TokenClaim::Aud,
            })?,
        Some(_) => {
            return Err(OidcError::TokenClaimInvalid {
                claim: TokenClaim::Aud,
            });
        }
    };
    if !audiences.iter().any(|aud| aud == client_id) {
        return Err(OidcError::TokenAudienceMismatch);
    }
    let expires_at =
        numeric_date(claims, TokenClaim::Exp)?.ok_or(OidcError::TokenClaimMissing {
            claim: TokenClaim::Exp,
        })?;
    let issued_at = numeric_date(claims, TokenClaim::Iat)?.ok_or(OidcError::TokenClaimMissing {
        claim: TokenClaim::Iat,
    })?;
    if now >= expires_at.saturating_add(CLOCK_SKEW_SECS) {
        return Err(OidcError::TokenExpired);
    }
    if issued_at > now.saturating_add(CLOCK_SKEW_SECS) {
        return Err(OidcError::TokenNotYetValid);
    }
    if let Some(not_before) = numeric_date(claims, TokenClaim::Nbf)?
        && not_before > now.saturating_add(CLOCK_SKEW_SECS)
    {
        return Err(OidcError::TokenNotYetValid);
    }
    Ok(Registered {
        issuer: iss.to_string(),
        audiences,
        expires_at,
        issued_at,
    })
}

// What an ID token must match besides the provider and client.
#[derive(Debug, Clone, Copy)]
pub struct IdTokenExpectations<'a> {
    // The `nonce` sent in the authorization request.
    pub nonce: &'a Secret,
    // The access token from the same response, for `at_hash`.
    pub access_token: Option<&'a Secret>,
}

// A verified ID token's claims.
#[derive(Clone)]
pub struct IdTokenClaims {
    pub issuer: String,
    pub subject: String,
    pub audiences: Vec<String>,
    pub expires_at: i64,
    pub issued_at: i64,
    // The provider's session id (`sid`), when it sends one.
    pub session_id: Option<String>,
    // Every claim of the token, for reading profile and group claims.
    pub claims: Object,
}

impl std::fmt::Debug for IdTokenClaims {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IdTokenClaims")
            .field("issuer", &self.issuer)
            .field("subject", &self.subject)
            .field("audiences", &self.audiences)
            .field("expires_at", &self.expires_at)
            .field("issued_at", &self.issued_at)
            .field("session_id", &self.session_id)
            .field("claim_names", &self.claims.keys().collect::<Vec<_>>())
            .finish()
    }
}

pub(crate) fn check_id_token(
    header: &Header,
    claims: Object,
    issuer: &str,
    client_id: &str,
    expected: &IdTokenExpectations<'_>,
    now: i64,
) -> Result<IdTokenClaims, OidcError> {
    // An ID token is untyped or a plain JWT; any other type is another
    // kind of token.
    if header
        .typ
        .as_deref()
        .is_some_and(|typ| !typ.eq_ignore_ascii_case("JWT"))
    {
        return Err(OidcError::TokenTypeRejected);
    }
    let registered = check_registered(&claims, issuer, client_id, now)?;

    // OpenID Connect Core 3.1.3.7 items 4 and 5, made strict: an azp must
    // be this client, and several audiences need one.
    match claims.get("azp") {
        None if registered.audiences.len() > 1 => return Err(OidcError::TokenAzpMismatch),
        None => {}
        Some(weaver_json::Value::String(azp)) if azp == client_id => {}
        Some(_) => return Err(OidcError::TokenAzpMismatch),
    }

    let subject = subject(&claims)?.ok_or(OidcError::TokenClaimMissing {
        claim: TokenClaim::Sub,
    })?;

    match claims.get("nonce") {
        None => {
            return Err(OidcError::TokenClaimMissing {
                claim: TokenClaim::Nonce,
            });
        }
        Some(weaver_json::Value::String(nonce))
            if !expected.nonce.is_empty() && expected.nonce.matches(nonce) => {}
        Some(_) => return Err(OidcError::NonceMismatch),
    }

    if let Some(at_hash) = claims.get("at_hash") {
        let at_hash = at_hash.as_str().ok_or(OidcError::TokenClaimInvalid {
            claim: TokenClaim::AtHash,
        })?;
        if let Some(access_token) = expected.access_token
            && !crate::secret::constant_time_eq(
                token_hash(header.alg, access_token.expose()).as_bytes(),
                at_hash.as_bytes(),
            )
        {
            return Err(OidcError::AtHashMismatch);
        }
    }

    let session_id = identifier(&claims, TokenClaim::Sid)?;
    Ok(IdTokenClaims {
        issuer: registered.issuer,
        subject,
        audiences: registered.audiences,
        expires_at: registered.expires_at,
        issued_at: registered.issued_at,
        session_id,
        claims,
    })
}

// The event a logout token must carry.
pub const BACKCHANNEL_LOGOUT_EVENT: &str = "http://schemas.openid.net/event/backchannel-logout";
// How long after its `iat` a logout token is accepted, in seconds. The
// specification asks providers for lifetimes of two minutes at most.
pub const LOGOUT_TOKEN_MAX_AGE_SECS: i64 = 300;

// A verified back-channel logout request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackChannelLogout {
    pub issuer: String,
    // The provider's subject, when the token names one.
    pub subject: Option<String>,
    // The provider session, when the token names one.
    pub session_id: Option<String>,
    // The token's `jti`. Refuse a second token with the same value from
    // the same issuer until `Self::remember_until`.
    pub token_id: String,
    pub issued_at: i64,
    pub expires_at: i64,
}

impl BackChannelLogout {
    // The subject, refusing a token that names only a provider session:
    // without `sub` it cannot be tied to a sign-in.
    pub fn require_subject(&self) -> Result<&str, OidcError> {
        self.subject
            .as_deref()
            .ok_or(OidcError::LogoutTokenSessionOnly)
    }

    // The last moment, in Unix seconds, this token could be accepted; its
    // `jti` must be remembered until then.
    pub fn remember_until(&self) -> i64 {
        self.expires_at
            .min(self.issued_at.saturating_add(LOGOUT_TOKEN_MAX_AGE_SECS))
            .saturating_add(CLOCK_SKEW_SECS)
    }
}

pub(crate) fn check_logout_token(
    header: &Header,
    claims: &Object,
    issuer: &str,
    client_id: &str,
    now: i64,
) -> Result<BackChannelLogout, OidcError> {
    // Explicit typing is recommended, not required; an untyped or plain JWT
    // is accepted, any other type is not a logout token.
    if let Some(typ) = header.typ.as_deref()
        && !is_logout_type(typ)
        && !typ.eq_ignore_ascii_case("JWT")
    {
        return Err(OidcError::TokenTypeRejected);
    }
    let registered = check_registered(claims, issuer, client_id, now)?;
    if now.saturating_sub(registered.issued_at) > LOGOUT_TOKEN_MAX_AGE_SECS {
        return Err(OidcError::TokenTooOld);
    }
    let subject = subject(claims)?;
    let session_id = identifier(claims, TokenClaim::Sid)?;
    if subject.is_none() && session_id.is_none() {
        return Err(OidcError::LogoutTokenSubjectMissing);
    }
    let has_event = claims
        .get("events")
        .and_then(weaver_json::Value::as_object)
        .and_then(|events| events.get(BACKCHANNEL_LOGOUT_EVENT))
        .is_some_and(weaver_json::Value::is_object);
    if !has_event {
        return Err(OidcError::LogoutTokenEventMissing);
    }
    if claims.contains_key("nonce") {
        return Err(OidcError::LogoutTokenNoncePresent);
    }
    let token_id = identifier(claims, TokenClaim::Jti)?.ok_or(OidcError::TokenClaimMissing {
        claim: TokenClaim::Jti,
    })?;
    Ok(BackChannelLogout {
        issuer: registered.issuer,
        subject,
        session_id,
        token_id,
        issued_at: registered.issued_at,
        expires_at: registered.expires_at,
    })
}

fn is_logout_type(typ: &str) -> bool {
    typ.eq_ignore_ascii_case("logout+jwt") || typ.eq_ignore_ascii_case("application/logout+jwt")
}

// `at_hash` of `access_token`: base64url of the left half of its hash.
// OpenID Connect Core 1.0 section 3.1.3.6 fixes the hash to the one of the
// token's signature algorithm.
fn token_hash(alg: SigningAlgorithm, access_token: &str) -> String {
    let digest = aws_lc_rs::digest::digest(alg.token_hash(), access_token.as_bytes());
    let bytes = digest.as_ref();
    URL_SAFE_NO_PAD.encode(&bytes[..bytes.len() / 2])
}

fn required_text(claims: &Object, claim: TokenClaim) -> Result<&str, OidcError> {
    match claims.get(claim.as_str()) {
        None => Err(OidcError::TokenClaimMissing { claim }),
        Some(weaver_json::Value::String(value)) => Ok(value),
        Some(_) => Err(OidcError::TokenClaimInvalid { claim }),
    }
}

pub(crate) fn subject(claims: &Object) -> Result<Option<String>, OidcError> {
    match claims.get("sub") {
        None => Ok(None),
        Some(weaver_json::Value::String(sub))
            if !sub.is_empty() && sub.len() <= MAX_SUBJECT_LEN =>
        {
            Ok(Some(sub.clone()))
        }
        Some(_) => Err(OidcError::TokenClaimInvalid {
            claim: TokenClaim::Sub,
        }),
    }
}

fn identifier(claims: &Object, claim: TokenClaim) -> Result<Option<String>, OidcError> {
    match claims.get(claim.as_str()) {
        None => Ok(None),
        Some(weaver_json::Value::String(value))
            if !value.is_empty() && value.len() <= MAX_IDENTIFIER_LEN =>
        {
            Ok(Some(value.clone()))
        }
        Some(_) => Err(OidcError::TokenClaimInvalid { claim }),
    }
}

// A NumericDate claim in whole seconds. Fractions are dropped.
fn numeric_date(claims: &Object, claim: TokenClaim) -> Result<Option<i64>, OidcError> {
    match claims.get(claim.as_str()) {
        None => Ok(None),
        Some(weaver_json::Value::Number(number)) => {
            if let Some(value) = number.as_i64() {
                return Ok(Some(value));
            }
            let value = number.as_f64();
            if value.is_finite() && value.abs() < 1e15 {
                Ok(Some(value.floor() as i64))
            } else {
                Err(OidcError::TokenClaimInvalid { claim })
            }
        }
        Some(_) => Err(OidcError::TokenClaimInvalid { claim }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn at_hash_matches_the_core_specification_example() {
        // OpenID Connect Core 1.0 Appendix A.3.
        assert_eq!(
            token_hash(
                SigningAlgorithm::RS256,
                "jHkWEdUXMU1BwAsC4vtUsZwnNvTIxEl0z9K3vx5KF0Y"
            ),
            "77QmUPtjPfzWtF2AnpK9RQ"
        );
    }

    fn encode(value: &weaver_json::Value) -> String {
        URL_SAFE_NO_PAD.encode(value.to_string())
    }

    #[test]
    fn header_rules() {
        let allowed = [SigningAlgorithm::RS256, SigningAlgorithm::ES256];
        let token = |header: weaver_json::Value| format!("{}.e30.c2ln", encode(&header));
        assert_eq!(
            read_header(&token(weaver_json::json!({"alg": "none"})), &allowed).unwrap_err(),
            OidcError::TokenAlgorithmRejected
        );
        assert_eq!(
            read_header(&token(weaver_json::json!({"alg": "HS256"})), &allowed).unwrap_err(),
            OidcError::TokenAlgorithmRejected
        );
        assert_eq!(
            read_header(&token(weaver_json::json!({"alg": "PS256"})), &allowed).unwrap_err(),
            OidcError::TokenAlgorithmRejected
        );
        assert_eq!(
            read_header(
                &token(weaver_json::json!({"alg": "ES256", "crit": ["exp"]})),
                &allowed
            )
            .unwrap_err(),
            OidcError::TokenHeaderUnsupported
        );
        assert_eq!(
            read_header(
                &token(weaver_json::json!({"alg": "ES256", "kid": 5})),
                &allowed
            )
            .unwrap_err(),
            OidcError::TokenMalformed
        );
        let header = read_header(
            &token(weaver_json::json!({"alg": "ES256", "kid": "k", "typ": "JWT"})),
            &allowed,
        )
        .unwrap();
        assert_eq!(header.alg, SigningAlgorithm::ES256);
        assert_eq!(header.kid.as_deref(), Some("k"));
        for bad in [
            "",
            "a.b",
            "a.b.c.d.e",
            "a..c",
            "!!.e30.c2ln",
            &"a".repeat(MAX_TOKEN_LEN + 1),
        ] {
            assert_eq!(
                read_header(bad, &allowed).unwrap_err(),
                OidcError::TokenMalformed
            );
        }
    }

    #[test]
    fn numeric_dates_accept_fractions_and_refuse_strings() {
        let claims = weaver_json::json!({"exp": 10, "iat": 10.9, "nbf": "10", "sub": 1e300})
            .as_object()
            .cloned()
            .unwrap();
        assert_eq!(numeric_date(&claims, TokenClaim::Exp).unwrap(), Some(10));
        assert_eq!(numeric_date(&claims, TokenClaim::Iat).unwrap(), Some(10));
        assert!(numeric_date(&claims, TokenClaim::Nbf).is_err());
        assert!(numeric_date(&claims, TokenClaim::Sub).is_err());
        assert_eq!(numeric_date(&claims, TokenClaim::Aud).unwrap(), None);
    }
}
