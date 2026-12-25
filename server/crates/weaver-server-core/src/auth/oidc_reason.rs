// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a provider sign-in did not finish, as the sign-in page is told.

use weaver_server_db::persistence::refusal_code::{OidcCode, RefusalCode, SignInCode};
use weaver_server_oidc::{OidcError, Reason};

// One reason, with one stable code. `Protocol` carries the provider side's
// own reasons under their own codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SignInReason {
    // No provider is saved and enabled, or this server has no login.
    NotAvailable,
    // The page that asked is not one of this server's.
    RequestRefused,
    // The sign-in is unknown, already used, or older than its lifetime.
    Expired,
    // The provider's settings changed while the sign-in was under way.
    ProviderChanged,
    // The account is not the allowed one.
    AccountNotAllowed,
    // The account is not in the required group.
    GroupRequired,
    // The provider sent no groups claim.
    GroupsMissing,
    // The groups claim is not a list of names.
    GroupsMalformed,
    // The groups claim lists more groups than are read.
    GroupsTooMany,
    // Linking an account needs a signed-in browser with a recent check.
    ReauthRequired,
    // The browser that started linking an account was signed out meanwhile.
    SessionEnded,
    // Too many failed attempts from this address.
    RateLimited,
    // This server could not store the result.
    Failed,
    Protocol(Reason),
}

impl SignInReason {
    // Every reason that is not the protocol's.
    pub const OWN: [Self; 13] = [
        Self::NotAvailable,
        Self::RequestRefused,
        Self::Expired,
        Self::ProviderChanged,
        Self::AccountNotAllowed,
        Self::GroupRequired,
        Self::GroupsMissing,
        Self::GroupsMalformed,
        Self::GroupsTooMany,
        Self::ReauthRequired,
        Self::SessionEnded,
        Self::RateLimited,
        Self::Failed,
    ];

    pub fn code(self) -> &'static str {
        RefusalCode::from(self).as_str()
    }

    // The reason a code names; `None` for one this build does not know.
    pub fn from_code(code: &str) -> Option<Self> {
        Self::OWN
            .into_iter()
            .find(|reason| reason.code() == code)
            .or_else(|| Reason::from_code(code).map(Self::Protocol))
    }
}

impl From<SignInReason> for RefusalCode {
    fn from(reason: SignInReason) -> Self {
        match reason {
            SignInReason::NotAvailable => Self::SignIn(SignInCode::NotAvailable),
            SignInReason::RequestRefused => Self::SignIn(SignInCode::RequestRefused),
            SignInReason::Expired => Self::SignIn(SignInCode::Expired),
            SignInReason::ProviderChanged => Self::SignIn(SignInCode::ProviderChanged),
            SignInReason::AccountNotAllowed => Self::SignIn(SignInCode::AccountNotAllowed),
            SignInReason::GroupRequired => Self::SignIn(SignInCode::GroupRequired),
            SignInReason::GroupsMissing => Self::SignIn(SignInCode::GroupsMissing),
            SignInReason::GroupsMalformed => Self::SignIn(SignInCode::GroupsMalformed),
            SignInReason::GroupsTooMany => Self::SignIn(SignInCode::GroupsTooMany),
            SignInReason::ReauthRequired => Self::SignIn(SignInCode::ReauthRequired),
            SignInReason::SessionEnded => Self::SignIn(SignInCode::SessionEnded),
            SignInReason::RateLimited => Self::SignIn(SignInCode::RateLimited),
            SignInReason::Failed => Self::SignIn(SignInCode::Failed),
            SignInReason::Protocol(reason) => Self::Oidc(oidc_code(reason)),
        }
    }
}

macro_rules! oidc_codes {
    ($($name:ident,)+) => {
        // The code of a reason of the provider's side.
        pub fn oidc_code(reason: Reason) -> OidcCode {
            match reason {
                $(Reason::$name => OidcCode::$name,)+
            }
        }
    };
}

oidc_codes! {
    IssuerInvalid,
    ClientIdInvalid,
    ClientSecretInvalid,
    RedirectUriInvalid,
    ScopeInvalid,
    GroupsClaimNameInvalid,
    CaCertificateInvalid,
    ProviderUnreachable,
    ProviderTimeout,
    ProviderTls,
    ProviderAddressRefused,
    ProviderUnavailable,
    ProviderHttpStatus,
    ResponseTooLarge,
    ResponseMalformed,
    DiscoveryInvalid,
    DiscoveryIssuerMismatch,
    DiscoveryUnsupported,
    JwksInvalid,
    KeyUnknown,
    CallbackMalformed,
    StateMismatch,
    IssuerParameterMissing,
    IssuerParameterMismatch,
    AuthorizationRefused,
    TokenRequestRefused,
    TokenResponseInvalid,
    TokenMalformed,
    TokenHeaderUnsupported,
    TokenTypeRejected,
    TokenAlgorithmRejected,
    TokenSignatureInvalid,
    TokenIssuerMismatch,
    TokenAudienceMismatch,
    TokenAzpMismatch,
    TokenExpired,
    TokenNotYetValid,
    TokenTooOld,
    TokenClaimMissing,
    TokenClaimInvalid,
    NonceMismatch,
    AtHashMismatch,
    UserInfoSubjectMismatch,
    UserInfoFormatUnsupported,
    LogoutTokenEventMissing,
    LogoutTokenNoncePresent,
    LogoutTokenSubjectMissing,
    LogoutTokenSessionOnly,
    LogoutTokenRepeated,
    RandomUnavailable,
}

impl From<OidcError> for SignInReason {
    fn from(error: OidcError) -> Self {
        Self::Protocol(error.reason())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    // The sign-in crate words its reasons itself: each goes by the same word
    // here, and no code is without a reason.
    #[test]
    fn a_providers_reason_and_its_code_are_one_word() {
        let codes: Vec<_> = Reason::ALL.iter().copied().map(oidc_code).collect();
        assert_eq!(codes, OidcCode::ALL);
        for reason in Reason::ALL.iter().copied() {
            assert_eq!(oidc_code(reason).as_str(), reason.code());
        }
    }

    #[test]
    fn every_reason_has_its_own_code_and_reads_back() {
        let all: Vec<_> = SignInReason::OWN
            .into_iter()
            .chain(Reason::ALL.iter().copied().map(SignInReason::Protocol))
            .collect();
        for reason in &all {
            assert_eq!(SignInReason::from_code(reason.code()), Some(*reason));
        }
        let codes: HashSet<_> = all.iter().map(|reason| reason.code()).collect();
        assert_eq!(codes.len(), all.len());
        assert_eq!(SignInReason::from_code("SOMETHING_ELSE"), None);
    }
}
