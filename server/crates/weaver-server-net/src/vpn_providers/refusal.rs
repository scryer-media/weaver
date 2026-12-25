// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::error::Refusal;

// Why a VPN provider account request was refused. Each variant is one
// sentence; `code` names the condition and is part of the API. No variant
// carries a password, code, token, session or key, and none quotes the
// provider's own words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VpnProviderRefusal {
    AccountNotFound,
    AccountLimitReached,
    AccountLabelLength,
    // The account's session was rejected earlier; it signs in again first.
    AccountNeedsSignIn,
    CredentialsMissing,
    // The provider's proxies take their key from a WireGuard configuration.
    ConfigurationMissing,
    // The provider's servers are given a key Weaver makes.
    ConfigurationNotTaken,
    // No provider has this id.
    ProviderUnknown,
    // The provider takes no sign-in.
    SignInNotSupported,
    // The provider's list cannot be narrowed this way.
    FilterUnsupported,
    FilterLength,
    // The provider refused the email or username, or the password.
    SignInRefused,
    // The provider refused the two-factor code.
    TotpRefused,
    // A two-factor code is six digits.
    TotpCodeInvalid,
    // The account's only second factor is a security key.
    Fido2Unsupported,
    // The session the provider opened does not reach its VPN servers.
    VpnScopeMissing,
    // The provider's answer did not prove it knows the password.
    ServerProofMismatch,
    // The account's password is stored in a scheme older than the sign-in
    // supports; changing the password at the provider moves it on.
    PasswordVersionUnsupported,
    // The provider no longer accepts the client version Weaver announces.
    ClientOutdated,
    // The provider rejected the stored session.
    SessionRejected,
    // No path on the Default outbound route carried the request to `host`.
    Unreachable { host: String },
    // `host` could not be resolved on the Default outbound route.
    DnsFailed { host: String },
    // `host` resolves to a private, loopback or unspecified address, which
    // provider requests are refused at.
    AddressRefused { host: String },
    // `host`'s certificate failed verification.
    TlsFailed { host: String },
    // `host` did not answer in time.
    TimedOut { host: String },
    // `host` refused the connection, as an address a DNS filter answers
    // with for a blocked name does.
    ConnectionRefused { host: String },
    // The route connected, and `host` dropped the connection.
    ConnectionFailed { host: String },
    // `host` answered with a redirect the request does not follow.
    Redirected { host: String },
    // The provider's answer could not be read.
    BadResponse,
    // The provider refused the request with this HTTP status and, when it
    // gave one, its own error code.
    ProviderError { status: u16, code: Option<i64> },
    VerificationInvalid,
    ServerNotFound,
    ServerSelectionInvalid,
}

impl VpnProviderRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::AccountNotFound => "VPN_ACCOUNT_NOT_FOUND",
            Self::AccountLimitReached => "VPN_ACCOUNT_LIMIT_REACHED",
            Self::AccountLabelLength => "VPN_ACCOUNT_LABEL_LENGTH",
            Self::AccountNeedsSignIn => "VPN_ACCOUNT_NEEDS_SIGN_IN",
            Self::CredentialsMissing => "VPN_SIGN_IN_CREDENTIALS_MISSING",
            Self::ConfigurationMissing => "VPN_CONFIGURATION_MISSING",
            Self::ConfigurationNotTaken => "VPN_CONFIGURATION_NOT_TAKEN",
            Self::ProviderUnknown => "VPN_PROVIDER_UNKNOWN",
            Self::SignInNotSupported => "VPN_SIGN_IN_NOT_SUPPORTED",
            Self::FilterUnsupported => "VPN_SERVER_FILTER_UNSUPPORTED",
            Self::FilterLength => "VPN_SERVER_FILTER_LENGTH",
            Self::SignInRefused => "VPN_SIGN_IN_REFUSED",
            Self::TotpRefused => "VPN_TOTP_REFUSED",
            Self::TotpCodeInvalid => "VPN_TOTP_CODE_INVALID",
            Self::Fido2Unsupported => "VPN_FIDO2_UNSUPPORTED",
            Self::VpnScopeMissing => "VPN_SCOPE_MISSING",
            Self::ServerProofMismatch => "VPN_SERVER_PROOF_MISMATCH",
            Self::PasswordVersionUnsupported => "VPN_PASSWORD_VERSION_UNSUPPORTED",
            Self::ClientOutdated => "VPN_CLIENT_OUTDATED",
            Self::SessionRejected => "VPN_SESSION_REJECTED",
            Self::Unreachable { .. } => "VPN_PROVIDER_UNREACHABLE",
            Self::DnsFailed { .. } => "VPN_PROVIDER_DNS_FAILED",
            Self::AddressRefused { .. } => "VPN_PROVIDER_ADDRESS_REFUSED",
            Self::TlsFailed { .. } => "VPN_PROVIDER_TLS_FAILED",
            Self::TimedOut { .. } => "VPN_PROVIDER_TIMED_OUT",
            Self::ConnectionRefused { .. } => "VPN_PROVIDER_CONNECTION_REFUSED",
            Self::ConnectionFailed { .. } => "VPN_PROVIDER_CONNECTION_FAILED",
            Self::Redirected { .. } => "VPN_PROVIDER_REDIRECTED",
            Self::BadResponse => "VPN_PROVIDER_BAD_RESPONSE",
            Self::ProviderError { .. } => "VPN_PROVIDER_ERROR",
            Self::VerificationInvalid => "VPN_VERIFICATION_INVALID",
            Self::ServerNotFound => "VPN_SERVER_NOT_FOUND",
            Self::ServerSelectionInvalid => "VPN_SERVER_SELECTION_INVALID",
        }
    }

    pub fn params(&self) -> serde_json::Map<String, serde_json::Value> {
        let value = match self {
            Self::AccountLimitReached => {
                serde_json::json!({ "limit": super::MAX_VPN_ACCOUNTS })
            }
            Self::AccountLabelLength => {
                serde_json::json!({ "max": super::MAX_VPN_ACCOUNT_LABEL })
            }
            Self::ServerSelectionInvalid => {
                serde_json::json!({ "max": super::MAX_VPN_SERVERS_PER_CREATE })
            }
            Self::FilterLength => {
                serde_json::json!({ "max": super::MAX_VPN_SERVER_TEXT_FILTER })
            }
            Self::ProviderError { status, code } => {
                serde_json::json!({ "status": status, "providerCode": code })
            }
            Self::Unreachable { host }
            | Self::DnsFailed { host }
            | Self::AddressRefused { host }
            | Self::TlsFailed { host }
            | Self::TimedOut { host }
            | Self::ConnectionRefused { host }
            | Self::ConnectionFailed { host }
            | Self::Redirected { host } => serde_json::json!({ "host": host }),
            _ => return serde_json::Map::new(),
        };
        match value {
            serde_json::Value::Object(map) => map,
            _ => serde_json::Map::new(),
        }
    }
}

impl std::fmt::Display for VpnProviderRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sentence = match self {
            Self::AccountNotFound => "VPN provider account does not exist",
            Self::AccountLimitReached => {
                return write!(
                    f,
                    "at most {} VPN provider accounts can be linked",
                    super::MAX_VPN_ACCOUNTS
                );
            }
            Self::AccountLabelLength => {
                return write!(
                    f,
                    "account label must contain 1–{} characters",
                    super::MAX_VPN_ACCOUNT_LABEL
                );
            }
            Self::AccountNeedsSignIn => "the account must sign in again first",
            Self::CredentialsMissing => {
                "the account's email or username, and password, are required"
            }
            Self::ConfigurationMissing => {
                "this VPN provider needs a WireGuard configuration from the account"
            }
            Self::ConfigurationNotTaken => {
                "this VPN provider takes no WireGuard configuration; Weaver registers its own keys"
            }
            Self::ProviderUnknown => "no VPN provider has this id",
            Self::SignInNotSupported => "this VPN provider takes no sign-in",
            Self::FilterUnsupported => "this VPN provider's servers cannot be filtered this way",
            Self::FilterLength => {
                return write!(
                    f,
                    "a server filter must contain at most {} characters",
                    super::MAX_VPN_SERVER_TEXT_FILTER
                );
            }
            Self::SignInRefused => "the provider refused the email or username, or the password",
            Self::TotpRefused => "the provider refused the two-factor code",
            Self::TotpCodeInvalid => "the two-factor code must be six digits",
            Self::Fido2Unsupported => {
                "the account's only second factor is a security key; enable an authenticator app code"
            }
            Self::VpnScopeMissing => "the account's session does not reach the VPN servers",
            Self::ServerProofMismatch => "the provider's answer failed its password proof",
            Self::PasswordVersionUnsupported => {
                "the account's password uses an older scheme; change it at the provider, then sign in again"
            }
            Self::ClientOutdated => "the provider no longer accepts this client version",
            Self::SessionRejected => "the provider rejected the session; sign in again",
            Self::Unreachable { host } => {
                return write!(f, "no path on the Default outbound route reached {host}");
            }
            Self::DnsFailed { host } => {
                return write!(
                    f,
                    "{host} could not be resolved on the Default outbound route"
                );
            }
            Self::AddressRefused { host } => {
                return write!(
                    f,
                    "{host} resolves to a private or local address, which provider requests are refused at"
                );
            }
            Self::TlsFailed { host } => {
                return write!(f, "{host}'s certificate failed verification");
            }
            Self::TimedOut { host } => return write!(f, "{host} did not answer in time"),
            Self::ConnectionRefused { host } => return write!(f, "{host} refused the connection"),
            Self::ConnectionFailed { host } => {
                return write!(f, "{host} dropped the connection before it answered");
            }
            Self::Redirected { host } => {
                return write!(f, "{host} answered with a redirect, which is not followed");
            }
            Self::BadResponse => "the provider's answer could not be read",
            Self::ProviderError { status, code } => {
                return match code {
                    Some(code) => write!(
                        f,
                        "the provider refused the request (HTTP {status}, code {code})"
                    ),
                    None => write!(f, "the provider refused the request (HTTP {status})"),
                };
            }
            Self::VerificationInvalid => "the verification answer is incomplete",
            Self::ServerNotFound => "the account lists no such server",
            Self::ServerSelectionInvalid => {
                return write!(f, "pick 1–{} servers", super::MAX_VPN_SERVERS_PER_CREATE);
            }
        };
        f.write_str(sentence)
    }
}

impl From<&VpnProviderRefusal> for Refusal {
    fn from(refusal: &VpnProviderRefusal) -> Self {
        Self {
            code: refusal.code(),
            message: refusal.to_string(),
            params: refusal.params(),
        }
    }
}

impl From<VpnProviderRefusal> for Refusal {
    fn from(refusal: VpnProviderRefusal) -> Self {
        Self::from(&refusal)
    }
}

impl From<VpnProviderRefusal> for weaver_server_db::persistence::StateError {
    fn from(refusal: VpnProviderRefusal) -> Self {
        Self::Refused(refusal.into())
    }
}
