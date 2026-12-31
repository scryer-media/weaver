// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one error type of this crate, and the stable reason code of each
// condition. Codes of the OAuth 2 layers (`pkce`, `client`) start with
// `OAUTH_`; codes of the OpenID Connect layer start with `OIDC_`.
//
// No error carries a secret, a token, an authorization code or a response
// body. The only provider text kept is the optional `error_description` of a
// refusal, cut short and stripped of control characters, for logs only.

use std::fmt;

// The stable reason codes, one per condition. A code names the condition, not
// the wording, and is API once released: never rename, reuse or repurpose one.
macro_rules! reasons {
    ($($(#[$meta:meta])* $name:ident => $code:literal,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Reason {
            $($(#[$meta])* $name,)+
        }

        impl Reason {
            pub const ALL: &'static [Self] = &[$(Self::$name,)+];

            pub fn code(self) -> &'static str {
                match self {
                    $(Self::$name => $code,)+
                }
            }

            // The reason a code names; `None` for one this build does not know.
            pub fn from_code(code: &str) -> Option<Self> {
                match code {
                    $($code => Some(Self::$name),)+
                    _ => None,
                }
            }
        }
    };
}

reasons! {
    // The issuer is not an absolute `https` URL without query or fragment
    // (plain `http` is accepted for loopback hosts only).
    IssuerInvalid => "OIDC_ISSUER_INVALID",
    // The client id is empty or too long.
    ClientIdInvalid => "OAUTH_CLIENT_ID_INVALID",
    // The client secret is empty.
    ClientSecretInvalid => "OAUTH_CLIENT_SECRET_INVALID",
    // The callback address is not an absolute `http` or `https` URL without
    // credentials or fragment.
    RedirectUriInvalid => "OAUTH_REDIRECT_URI_INVALID",
    // An extra scope is not a valid scope token.
    ScopeInvalid => "OAUTH_SCOPE_INVALID",
    // The groups claim name is empty, too long, or names a claim that is not
    // allowed to carry groups.
    GroupsClaimNameInvalid => "OIDC_GROUPS_CLAIM_NAME_INVALID",
    // The private CA certificate could not be read.
    CaCertificateInvalid => "OAUTH_CA_CERTIFICATE_INVALID",
    // The provider could not be reached.
    ProviderUnreachable => "OAUTH_PROVIDER_UNREACHABLE",
    // The provider did not answer in time.
    ProviderTimeout => "OAUTH_PROVIDER_TIMEOUT",
    // The provider's certificate was refused.
    ProviderTls => "OAUTH_PROVIDER_TLS",
    // The provider's address is private and private addresses are not allowed.
    ProviderAddressRefused => "OAUTH_PROVIDER_ADDRESS_REFUSED",
    // A fetch from this endpoint failed moments ago; no new request is
    // made until a short wait has passed.
    ProviderUnavailable => "OAUTH_PROVIDER_UNAVAILABLE",
    // The provider answered with an unexpected HTTP status.
    ProviderHttpStatus => "OAUTH_PROVIDER_HTTP_STATUS",
    // The provider's answer is larger than the limit for that endpoint.
    ResponseTooLarge => "OAUTH_RESPONSE_TOO_LARGE",
    // The provider's answer is not the JSON the protocol requires.
    ResponseMalformed => "OAUTH_RESPONSE_MALFORMED",
    // The discovery document lacks a required field or carries an invalid one.
    DiscoveryInvalid => "OIDC_DISCOVERY_INVALID",
    // The discovery document names another issuer.
    DiscoveryIssuerMismatch => "OIDC_DISCOVERY_ISSUER_MISMATCH",
    // The provider does not offer something this client needs.
    DiscoveryUnsupported => "OIDC_DISCOVERY_UNSUPPORTED",
    // The provider's key set holds no usable signing key.
    JwksInvalid => "OIDC_JWKS_INVALID",
    // No key of the provider matches the token.
    KeyUnknown => "OIDC_KEY_UNKNOWN",
    // The callback is missing a parameter or repeats one.
    CallbackMalformed => "OAUTH_CALLBACK_MALFORMED",
    // The callback's `state` is not the one this sign-in was started with.
    StateMismatch => "OAUTH_STATE_MISMATCH",
    // The provider announces the `iss` response parameter, and the callback
    // lacks it.
    IssuerParameterMissing => "OAUTH_ISS_PARAMETER_MISSING",
    // The callback's `iss` parameter names another issuer.
    IssuerParameterMismatch => "OAUTH_ISS_PARAMETER_MISMATCH",
    // The provider refused the authorization request.
    AuthorizationRefused => "OAUTH_AUTHORIZATION_REFUSED",
    // The provider refused the code exchange.
    TokenRequestRefused => "OAUTH_TOKEN_REQUEST_REFUSED",
    // The token response lacks the ID token or is not a Bearer response.
    TokenResponseInvalid => "OAUTH_TOKEN_RESPONSE_INVALID",
    // The token is not a well-formed signed JWT.
    TokenMalformed => "OIDC_TOKEN_MALFORMED",
    // The token's header carries a field this client does not process.
    TokenHeaderUnsupported => "OIDC_TOKEN_HEADER_UNSUPPORTED",
    // The token's `typ` header is wrong for its use.
    TokenTypeRejected => "OIDC_TOKEN_TYPE_REJECTED",
    // The token's algorithm is not an allowed asymmetric one.
    TokenAlgorithmRejected => "OIDC_TOKEN_ALGORITHM_REJECTED",
    // The token's signature does not verify.
    TokenSignatureInvalid => "OIDC_TOKEN_SIGNATURE_INVALID",
    // The token's `iss` is not the provider's issuer.
    TokenIssuerMismatch => "OIDC_TOKEN_ISSUER_MISMATCH",
    // The token's `aud` does not include this client.
    TokenAudienceMismatch => "OIDC_TOKEN_AUDIENCE_MISMATCH",
    // The token's `azp` is missing where required, or is another client.
    TokenAzpMismatch => "OIDC_TOKEN_AZP_MISMATCH",
    // The token has expired.
    TokenExpired => "OIDC_TOKEN_EXPIRED",
    // The token's `iat` or `nbf` is in the future.
    TokenNotYetValid => "OIDC_TOKEN_NOT_YET_VALID",
    // The token was issued longer ago than its use allows.
    TokenTooOld => "OIDC_TOKEN_TOO_OLD",
    // A claim the token must carry is missing.
    TokenClaimMissing => "OIDC_TOKEN_CLAIM_MISSING",
    // A claim has the wrong type or an out-of-range value.
    TokenClaimInvalid => "OIDC_TOKEN_CLAIM_INVALID",
    // The ID token's `nonce` is not the one this sign-in was started with.
    NonceMismatch => "OIDC_NONCE_MISMATCH",
    // The ID token's `at_hash` does not match the access token.
    AtHashMismatch => "OIDC_AT_HASH_MISMATCH",
    // The UserInfo `sub` is not the ID token's `sub`.
    UserInfoSubjectMismatch => "OIDC_USERINFO_SUBJECT_MISMATCH",
    // The UserInfo answer is a signed or encrypted JWT, which this client
    // does not request.
    UserInfoFormatUnsupported => "OIDC_USERINFO_FORMAT_UNSUPPORTED",
    // The logout token's `events` claim lacks the back-channel logout event.
    LogoutTokenEventMissing => "OIDC_LOGOUT_TOKEN_EVENT_MISSING",
    // The logout token carries a `nonce`, which it must not.
    LogoutTokenNoncePresent => "OIDC_LOGOUT_TOKEN_NONCE_PRESENT",
    // The logout token carries neither `sub` nor `sid`.
    LogoutTokenSubjectMissing => "OIDC_LOGOUT_TOKEN_SUBJECT_MISSING",
    // The logout token names a provider session only, with no `sub`.
    LogoutTokenSessionOnly => "OIDC_LOGOUT_TOKEN_SESSION_ONLY",
    // The logout token was already used.
    LogoutTokenRepeated => "OIDC_LOGOUT_TOKEN_REPEATED",
    // Secure random bytes could not be drawn.
    RandomUnavailable => "OAUTH_RANDOM_UNAVAILABLE",
}

// The provider endpoint an HTTP failure happened at, so a settings check
// can name the failing step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    Discovery,
    Jwks,
    Token,
    UserInfo,
}

impl Endpoint {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Discovery => "discovery",
            Self::Jwks => "jwks",
            Self::Token => "token",
            Self::UserInfo => "userinfo",
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// The registered OAuth 2.0 and OpenID Connect error codes a provider may
// return in an authorization or token error response. These are protocol
// values, not prose; anything else is `ProviderErrorCode::Other`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderErrorCode {
    InvalidRequest,
    UnauthorizedClient,
    AccessDenied,
    UnsupportedResponseType,
    InvalidScope,
    ServerError,
    TemporarilyUnavailable,
    InteractionRequired,
    LoginRequired,
    AccountSelectionRequired,
    ConsentRequired,
    InvalidRequestUri,
    InvalidRequestObject,
    RequestNotSupported,
    RequestUriNotSupported,
    RegistrationNotSupported,
    InvalidClient,
    InvalidGrant,
    UnsupportedGrantType,
    Other,
}

impl ProviderErrorCode {
    pub fn from_protocol(value: &str) -> Self {
        match value {
            "invalid_request" => Self::InvalidRequest,
            "unauthorized_client" => Self::UnauthorizedClient,
            "access_denied" => Self::AccessDenied,
            "unsupported_response_type" => Self::UnsupportedResponseType,
            "invalid_scope" => Self::InvalidScope,
            "server_error" => Self::ServerError,
            "temporarily_unavailable" => Self::TemporarilyUnavailable,
            "interaction_required" => Self::InteractionRequired,
            "login_required" => Self::LoginRequired,
            "account_selection_required" => Self::AccountSelectionRequired,
            "consent_required" => Self::ConsentRequired,
            "invalid_request_uri" => Self::InvalidRequestUri,
            "invalid_request_object" => Self::InvalidRequestObject,
            "request_not_supported" => Self::RequestNotSupported,
            "request_uri_not_supported" => Self::RequestUriNotSupported,
            "registration_not_supported" => Self::RegistrationNotSupported,
            "invalid_client" => Self::InvalidClient,
            "invalid_grant" => Self::InvalidGrant,
            "unsupported_grant_type" => Self::UnsupportedGrantType,
            _ => Self::Other,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::UnauthorizedClient => "unauthorized_client",
            Self::AccessDenied => "access_denied",
            Self::UnsupportedResponseType => "unsupported_response_type",
            Self::InvalidScope => "invalid_scope",
            Self::ServerError => "server_error",
            Self::TemporarilyUnavailable => "temporarily_unavailable",
            Self::InteractionRequired => "interaction_required",
            Self::LoginRequired => "login_required",
            Self::AccountSelectionRequired => "account_selection_required",
            Self::ConsentRequired => "consent_required",
            Self::InvalidRequestUri => "invalid_request_uri",
            Self::InvalidRequestObject => "invalid_request_object",
            Self::RequestNotSupported => "request_not_supported",
            Self::RequestUriNotSupported => "request_uri_not_supported",
            Self::RegistrationNotSupported => "registration_not_supported",
            Self::InvalidClient => "invalid_client",
            Self::InvalidGrant => "invalid_grant",
            Self::UnsupportedGrantType => "unsupported_grant_type",
            Self::Other => "other",
        }
    }
}

// A field of the discovery document this client reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscoveryField {
    Issuer,
    AuthorizationEndpoint,
    TokenEndpoint,
    JwksUri,
    UserinfoEndpoint,
    ResponseTypesSupported,
    ResponseModesSupported,
    GrantTypesSupported,
    CodeChallengeMethodsSupported,
    IdTokenSigningAlgValuesSupported,
    TokenEndpointAuthMethodsSupported,
    ScopesSupported,
    AuthorizationResponseIssParameterSupported,
}

impl DiscoveryField {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Issuer => "issuer",
            Self::AuthorizationEndpoint => "authorization_endpoint",
            Self::TokenEndpoint => "token_endpoint",
            Self::JwksUri => "jwks_uri",
            Self::UserinfoEndpoint => "userinfo_endpoint",
            Self::ResponseTypesSupported => "response_types_supported",
            Self::ResponseModesSupported => "response_modes_supported",
            Self::GrantTypesSupported => "grant_types_supported",
            Self::CodeChallengeMethodsSupported => "code_challenge_methods_supported",
            Self::IdTokenSigningAlgValuesSupported => "id_token_signing_alg_values_supported",
            Self::TokenEndpointAuthMethodsSupported => "token_endpoint_auth_methods_supported",
            Self::ScopesSupported => "scopes_supported",
            Self::AuthorizationResponseIssParameterSupported => {
                "authorization_response_iss_parameter_supported"
            }
        }
    }
}

impl fmt::Display for DiscoveryField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// Something this client needs a provider to offer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscoveryFeature {
    CodeResponseType,
    QueryResponseMode,
    AuthorizationCodeGrant,
    PkceS256,
    SigningAlgorithm,
    ClientAuthentication,
}

impl DiscoveryFeature {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodeResponseType => "the code response type",
            Self::QueryResponseMode => "the query response mode",
            Self::AuthorizationCodeGrant => "the authorization code grant",
            Self::PkceS256 => "PKCE with S256",
            Self::SigningAlgorithm => "an allowed ID token signing algorithm",
            Self::ClientAuthentication => "client_secret_basic or client_secret_post",
        }
    }
}

impl fmt::Display for DiscoveryFeature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// A token claim this client checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenClaim {
    Iss,
    Aud,
    Exp,
    Iat,
    Nbf,
    Sub,
    Nonce,
    AtHash,
    Sid,
    Jti,
}

impl TokenClaim {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Iss => "iss",
            Self::Aud => "aud",
            Self::Exp => "exp",
            Self::Iat => "iat",
            Self::Nbf => "nbf",
            Self::Sub => "sub",
            Self::Nonce => "nonce",
            Self::AtHash => "at_hash",
            Self::Sid => "sid",
            Self::Jti => "jti",
        }
    }
}

impl fmt::Display for TokenClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// The longest provider `error_description` kept, in characters.
const MAX_DESCRIPTION_CHARS: usize = 200;

// Keeps a provider's `error_description` safe to log: printable characters
// only, cut to a fixed length. Never used to decide anything.
pub(crate) fn sanitize_description(raw: Option<&str>) -> Option<String> {
    let cleaned: String = raw?
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_DESCRIPTION_CHARS)
        .collect();
    let trimmed = cleaned.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

// Every way this crate refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OidcError {
    #[error("the issuer must be an absolute https URL without query or fragment")]
    IssuerInvalid,
    #[error("the client id is invalid")]
    ClientIdInvalid,
    #[error("the client secret is empty")]
    ClientSecretInvalid,
    #[error("the callback address is invalid")]
    RedirectUriInvalid,
    #[error("an extra scope is not a valid scope")]
    ScopeInvalid,
    #[error("the groups claim name is not allowed")]
    GroupsClaimNameInvalid,
    #[error("the CA certificate could not be read")]
    CaCertificateInvalid,
    #[error("the provider's {endpoint} endpoint could not be reached")]
    ProviderUnreachable { endpoint: Endpoint },
    #[error("the provider's {endpoint} endpoint did not answer in time")]
    ProviderTimeout { endpoint: Endpoint },
    #[error("the certificate of the provider's {endpoint} endpoint was refused")]
    ProviderTls { endpoint: Endpoint },
    #[error("the address of the provider's {endpoint} endpoint is not allowed")]
    ProviderAddressRefused { endpoint: Endpoint },
    #[error("the provider's {endpoint} endpoint failed moments ago; retry shortly")]
    ProviderUnavailable { endpoint: Endpoint },
    #[error("the provider's {endpoint} endpoint answered with HTTP status {status}")]
    ProviderHttpStatus { endpoint: Endpoint, status: u16 },
    #[error("the provider's {endpoint} answer is larger than {limit} bytes")]
    ResponseTooLarge { endpoint: Endpoint, limit: usize },
    #[error("the provider's {endpoint} answer is malformed")]
    ResponseMalformed { endpoint: Endpoint },
    #[error("the discovery document has a missing or invalid {field}")]
    DiscoveryInvalid { field: DiscoveryField },
    #[error("the discovery document names another issuer")]
    DiscoveryIssuerMismatch,
    #[error("the provider does not support {feature}")]
    DiscoveryUnsupported { feature: DiscoveryFeature },
    #[error("the provider's key set holds no usable signing key")]
    JwksInvalid,
    #[error("no provider key matches the token")]
    KeyUnknown,
    #[error("the sign-in callback is malformed")]
    CallbackMalformed,
    #[error("the sign-in callback does not belong to this sign-in")]
    StateMismatch,
    #[error("the sign-in callback lacks the issuer parameter")]
    IssuerParameterMissing,
    #[error("the sign-in callback names another issuer")]
    IssuerParameterMismatch,
    #[error("the provider refused the sign-in ({})", code.as_str())]
    AuthorizationRefused {
        code: ProviderErrorCode,
        description: Option<String>,
    },
    #[error("the provider refused the code exchange ({})", code.as_str())]
    TokenRequestRefused {
        code: ProviderErrorCode,
        status: u16,
        description: Option<String>,
    },
    #[error("the token response is invalid")]
    TokenResponseInvalid,
    #[error("the token is malformed")]
    TokenMalformed,
    #[error("the token header carries an unsupported field")]
    TokenHeaderUnsupported,
    #[error("the token type is wrong for its use")]
    TokenTypeRejected,
    #[error("the token algorithm is not allowed")]
    TokenAlgorithmRejected,
    #[error("the token signature is invalid")]
    TokenSignatureInvalid,
    #[error("the token was issued by another issuer")]
    TokenIssuerMismatch,
    #[error("the token was issued for another client")]
    TokenAudienceMismatch,
    #[error("the token's authorized party is not this client")]
    TokenAzpMismatch,
    #[error("the token has expired")]
    TokenExpired,
    #[error("the token is not valid yet")]
    TokenNotYetValid,
    #[error("the token is too old")]
    TokenTooOld,
    #[error("the token lacks the {claim} claim")]
    TokenClaimMissing { claim: TokenClaim },
    #[error("the token's {claim} claim is invalid")]
    TokenClaimInvalid { claim: TokenClaim },
    #[error("the token does not belong to this sign-in")]
    NonceMismatch,
    #[error("the token's access token hash does not match")]
    AtHashMismatch,
    #[error("the user info belongs to another subject")]
    UserInfoSubjectMismatch,
    #[error("the user info answer is in an unsupported format")]
    UserInfoFormatUnsupported,
    #[error("the logout token lacks the back-channel logout event")]
    LogoutTokenEventMissing,
    #[error("the logout token carries a nonce")]
    LogoutTokenNoncePresent,
    #[error("the logout token names neither a subject nor a session")]
    LogoutTokenSubjectMissing,
    #[error("the logout token names a provider session only")]
    LogoutTokenSessionOnly,
    #[error("secure random bytes are unavailable")]
    RandomUnavailable,
}

impl OidcError {
    // The stable reason of this condition.
    pub fn reason(&self) -> Reason {
        match self {
            Self::IssuerInvalid => Reason::IssuerInvalid,
            Self::ClientIdInvalid => Reason::ClientIdInvalid,
            Self::ClientSecretInvalid => Reason::ClientSecretInvalid,
            Self::RedirectUriInvalid => Reason::RedirectUriInvalid,
            Self::ScopeInvalid => Reason::ScopeInvalid,
            Self::GroupsClaimNameInvalid => Reason::GroupsClaimNameInvalid,
            Self::CaCertificateInvalid => Reason::CaCertificateInvalid,
            Self::ProviderUnreachable { .. } => Reason::ProviderUnreachable,
            Self::ProviderTimeout { .. } => Reason::ProviderTimeout,
            Self::ProviderTls { .. } => Reason::ProviderTls,
            Self::ProviderAddressRefused { .. } => Reason::ProviderAddressRefused,
            Self::ProviderUnavailable { .. } => Reason::ProviderUnavailable,
            Self::ProviderHttpStatus { .. } => Reason::ProviderHttpStatus,
            Self::ResponseTooLarge { .. } => Reason::ResponseTooLarge,
            Self::ResponseMalformed { .. } => Reason::ResponseMalformed,
            Self::DiscoveryInvalid { .. } => Reason::DiscoveryInvalid,
            Self::DiscoveryIssuerMismatch => Reason::DiscoveryIssuerMismatch,
            Self::DiscoveryUnsupported { .. } => Reason::DiscoveryUnsupported,
            Self::JwksInvalid => Reason::JwksInvalid,
            Self::KeyUnknown => Reason::KeyUnknown,
            Self::CallbackMalformed => Reason::CallbackMalformed,
            Self::StateMismatch => Reason::StateMismatch,
            Self::IssuerParameterMissing => Reason::IssuerParameterMissing,
            Self::IssuerParameterMismatch => Reason::IssuerParameterMismatch,
            Self::AuthorizationRefused { .. } => Reason::AuthorizationRefused,
            Self::TokenRequestRefused { .. } => Reason::TokenRequestRefused,
            Self::TokenResponseInvalid => Reason::TokenResponseInvalid,
            Self::TokenMalformed => Reason::TokenMalformed,
            Self::TokenHeaderUnsupported => Reason::TokenHeaderUnsupported,
            Self::TokenTypeRejected => Reason::TokenTypeRejected,
            Self::TokenAlgorithmRejected => Reason::TokenAlgorithmRejected,
            Self::TokenSignatureInvalid => Reason::TokenSignatureInvalid,
            Self::TokenIssuerMismatch => Reason::TokenIssuerMismatch,
            Self::TokenAudienceMismatch => Reason::TokenAudienceMismatch,
            Self::TokenAzpMismatch => Reason::TokenAzpMismatch,
            Self::TokenExpired => Reason::TokenExpired,
            Self::TokenNotYetValid => Reason::TokenNotYetValid,
            Self::TokenTooOld => Reason::TokenTooOld,
            Self::TokenClaimMissing { .. } => Reason::TokenClaimMissing,
            Self::TokenClaimInvalid { .. } => Reason::TokenClaimInvalid,
            Self::NonceMismatch => Reason::NonceMismatch,
            Self::AtHashMismatch => Reason::AtHashMismatch,
            Self::UserInfoSubjectMismatch => Reason::UserInfoSubjectMismatch,
            Self::UserInfoFormatUnsupported => Reason::UserInfoFormatUnsupported,
            Self::LogoutTokenEventMissing => Reason::LogoutTokenEventMissing,
            Self::LogoutTokenNoncePresent => Reason::LogoutTokenNoncePresent,
            Self::LogoutTokenSubjectMissing => Reason::LogoutTokenSubjectMissing,
            Self::LogoutTokenSessionOnly => Reason::LogoutTokenSessionOnly,
            Self::RandomUnavailable => Reason::RandomUnavailable,
        }
    }

    // The endpoint an HTTP failure happened at, if this is one.
    pub fn endpoint(&self) -> Option<Endpoint> {
        match self {
            Self::ProviderUnreachable { endpoint, .. }
            | Self::ProviderTimeout { endpoint, .. }
            | Self::ProviderTls { endpoint, .. }
            | Self::ProviderAddressRefused { endpoint, .. }
            | Self::ProviderUnavailable { endpoint, .. }
            | Self::ProviderHttpStatus { endpoint, .. }
            | Self::ResponseTooLarge { endpoint, .. }
            | Self::ResponseMalformed { endpoint, .. } => Some(*endpoint),
            Self::TokenRequestRefused { .. } | Self::TokenResponseInvalid => Some(Endpoint::Token),
            Self::UserInfoSubjectMismatch | Self::UserInfoFormatUnsupported => {
                Some(Endpoint::UserInfo)
            }
            Self::DiscoveryInvalid { .. }
            | Self::DiscoveryIssuerMismatch
            | Self::DiscoveryUnsupported { .. } => Some(Endpoint::Discovery),
            Self::JwksInvalid => Some(Endpoint::Jwks),
            Self::IssuerInvalid
            | Self::ClientIdInvalid
            | Self::ClientSecretInvalid
            | Self::RedirectUriInvalid
            | Self::ScopeInvalid
            | Self::GroupsClaimNameInvalid
            | Self::CaCertificateInvalid
            | Self::KeyUnknown
            | Self::CallbackMalformed
            | Self::StateMismatch
            | Self::IssuerParameterMissing
            | Self::IssuerParameterMismatch
            | Self::AuthorizationRefused { .. }
            | Self::TokenMalformed
            | Self::TokenHeaderUnsupported
            | Self::TokenTypeRejected
            | Self::TokenAlgorithmRejected
            | Self::TokenSignatureInvalid
            | Self::TokenIssuerMismatch
            | Self::TokenAudienceMismatch
            | Self::TokenAzpMismatch
            | Self::TokenExpired
            | Self::TokenNotYetValid
            | Self::TokenTooOld
            | Self::TokenClaimMissing { .. }
            | Self::TokenClaimInvalid { .. }
            | Self::NonceMismatch
            | Self::AtHashMismatch
            | Self::LogoutTokenEventMissing
            | Self::LogoutTokenNoncePresent
            | Self::LogoutTokenSubjectMissing
            | Self::LogoutTokenSessionOnly
            | Self::RandomUnavailable => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn reason_codes_are_distinct_prefixed_and_screaming_snake() {
        let distinct = Reason::ALL
            .iter()
            .map(|reason| reason.code())
            .collect::<BTreeSet<_>>();
        assert_eq!(distinct.len(), Reason::ALL.len(), "a code is used twice");
        for reason in Reason::ALL {
            let code = reason.code();
            assert_eq!(Reason::from_code(code), Some(*reason));
            assert!(
                code.starts_with("OIDC_") || code.starts_with("OAUTH_"),
                "{code} lacks the OAUTH_ or OIDC_ prefix"
            );
            assert!(
                code.chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'),
                "{code} is not SCREAMING_SNAKE"
            );
        }
    }

    #[test]
    fn an_unknown_code_names_no_reason() {
        assert_eq!(Reason::from_code("OIDC_SOMETHING_NEW"), None);
        assert_eq!(Reason::from_code(""), None);
    }

    #[test]
    fn descriptions_are_cut_and_stripped() {
        let long = "x".repeat(500);
        assert_eq!(
            sanitize_description(Some(&long)).map(|d| d.len()),
            Some(MAX_DESCRIPTION_CHARS)
        );
        assert_eq!(
            sanitize_description(Some("bad\r\nline\u{1b}[31m")).as_deref(),
            Some("badline[31m")
        );
        assert_eq!(sanitize_description(Some(" \n ")), None);
    }
}
