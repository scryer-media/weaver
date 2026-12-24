// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a provider sign-in did not finish, as the sign-in page is told.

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
        match self {
            Self::NotAvailable => "SIGN_IN_NOT_AVAILABLE",
            Self::RequestRefused => "SIGN_IN_REQUEST_REFUSED",
            Self::Expired => "SIGN_IN_EXPIRED",
            Self::ProviderChanged => "SIGN_IN_PROVIDER_CHANGED",
            Self::AccountNotAllowed => "SIGN_IN_ACCOUNT_NOT_ALLOWED",
            Self::GroupRequired => "SIGN_IN_GROUP_REQUIRED",
            Self::GroupsMissing => "SIGN_IN_GROUPS_MISSING",
            Self::GroupsMalformed => "SIGN_IN_GROUPS_MALFORMED",
            Self::GroupsTooMany => "SIGN_IN_GROUPS_TOO_MANY",
            Self::ReauthRequired => "SIGN_IN_REAUTH_REQUIRED",
            Self::SessionEnded => "SIGN_IN_SESSION_ENDED",
            Self::RateLimited => "SIGN_IN_RATE_LIMITED",
            Self::Failed => "SIGN_IN_FAILED",
            Self::Protocol(reason) => reason.code(),
        }
    }

    // The reason a code names; `None` for one this build does not know.
    pub fn from_code(code: &str) -> Option<Self> {
        Self::OWN
            .into_iter()
            .find(|reason| reason.code() == code)
            .or_else(|| Reason::from_code(code).map(Self::Protocol))
    }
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
