// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stable codes an HTTP refusal sends as `code` beside `error`, and a
// GraphQL error in `extensions.code`. Machine
// clients match the code, never the sentence or the HTTP status alone. A
// released code is API: the sentence may be reworded, but a code is never
// renamed, reused or repurposed.

use weaver_server_core::auth::oidc_reason::SignInReason;
use weaver_server_core::auth::oidc_sign_in::ProviderRefusalCode;
use weaver_server_core::auth::pairing::PairingErrorCode;
use weaver_server_core::auth::{OneTimeCodeRefusal, PasskeyRefusal};
use weaver_server_core::posting::{PostingRefusalCode, store::TorrentCode};
use weaver_server_core::{Protocol, Refusal};

use crate::client_import::ClientConfigCode;
use crate::rules::RuleErrorCode;

// The code a stored refusal carries, made of the refusal alone: the type that
// refused gave it, so no text of the API's own passes for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CarriedCode(&'static str);

macro_rules! refusal_codes {
    ($($(#[$meta:meta])* $name:ident => $code:literal,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum RefusalCode {
            $($(#[$meta])* $name,)+
            // Refusals that carry codes of their own, under those codes.
            Passkey(PasskeyRefusal),
            OneTimeCode(OneTimeCodeRefusal),
            SignIn(SignInReason),
            Provider(ProviderRefusalCode),
            Pairing(PairingErrorCode),
            Posting(PostingRefusalCode),
            Torrent(TorrentCode),
            ClientConfig(ClientConfigCode),
            Rule(RuleErrorCode),
            Carried(CarriedCode),
            // The protocol is turned off.
            Disabled(Protocol),
        }

        impl RefusalCode {
            // Every code that is not another type's.
            pub const OWN: &'static [Self] = &[$(Self::$name,)+];

            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $code,)+
                    Self::Passkey(refusal) => refusal.code(),
                    Self::OneTimeCode(refusal) => refusal.code(),
                    Self::SignIn(reason) => reason.code(),
                    Self::Provider(code) => code.as_str(),
                    Self::Pairing(code) => code.as_str(),
                    Self::Posting(code) => code.as_str(),
                    Self::Torrent(code) => code.as_str(),
                    Self::ClientConfig(code) => code.as_str(),
                    Self::Rule(code) => code.as_str(),
                    Self::Carried(CarriedCode(code)) => code,
                    Self::Disabled(protocol) => protocol.names().disabled_code.as_str(),
                }
            }
        }

        impl From<&Refusal> for RefusalCode {
            fn from(refusal: &Refusal) -> Self {
                Self::Carried(CarriedCode(refusal.code))
            }
        }

    };
}

refusal_codes! {
    // 401: an API key was presented (`Authorization: Bearer` or `X-API-Key`)
    // and refused: malformed, conflicting between the two headers, unknown,
    // or revoked.
    InvalidApiKey => "INVALID_API_KEY",
    // 401: no API key was presented and no login or browser session the
    // endpoint accepts came with the request.
    AuthenticationRequired => "AUTHENTICATION_REQUIRED",
    // 403: a browser session came with the request but failed its origin or
    // CSRF binding.
    BrowserVerificationRequired => "BROWSER_VERIFICATION_REQUIRED",
    // 403: the caller is known, and its scope does not allow the request.
    // Sent by the `/api` handlers; the same code GraphQL's scope guards
    // put in `extensions.code`.
    Forbidden => "FORBIDDEN",
    // 413: an authenticated request's body is larger than the endpoint takes,
    // by its declared length or by the bytes that arrived.
    RequestTooLarge => "REQUEST_TOO_LARGE",

    // The MCP endpoint's, sent before rmcp sees the request.
    //
    // 403: the endpoint is turned off, by the stored switch or by
    // `WEAVER_MCP_ENABLED`. Sent before any other check.
    McpDisabled => "MCP_DISABLED",
    // 403: the request came from a browser page on an origin the GraphQL
    // socket would refuse.
    McpOriginNotAllowed => "MCP_ORIGIN_NOT_ALLOWED",
    // 401: no API key came with the request; a browser session or local
    // access is not one.
    McpApiKeyRequired => "MCP_API_KEY_REQUIRED",
    // 401: an API key was presented and refused.
    McpApiKeyInvalid => "MCP_API_KEY_INVALID",
    // 413: the body is larger than the endpoint takes.
    McpRequestTooLarge => "MCP_REQUEST_TOO_LARGE",
    // 400: the body could not be read.
    McpRequestBodyUnreadable => "MCP_REQUEST_BODY_UNREADABLE",

    // What a status means, for a refusal that names no code of its own.
    NotFound => "NOT_FOUND",
    InvalidInput => "INVALID_INPUT",
    Conflict => "CONFLICT",
    UploadTooLarge => "UPLOAD_TOO_LARGE",
    RateLimited => "RATE_LIMITED",
    ReauthRequired => "REAUTH_REQUIRED",
    Internal => "INTERNAL",

    // Signing in and out.
    InvalidBrowserRequest => "INVALID_BROWSER_REQUEST",
    InvalidProxyProtocol => "INVALID_PROXY_PROTOCOL",
    LoginNotEnabled => "LOGIN_NOT_ENABLED",
    PasswordLoginDisabled => "PASSWORD_LOGIN_DISABLED",
    InvalidPassword => "INVALID_PASSWORD",
    OneTimeCodeRequired => "ONE_TIME_CODE_REQUIRED",
    PasskeyRequestInvalid => "PASSKEY_REQUEST_INVALID",
    SessionRevocationFailed => "SESSION_REVOCATION_FAILED",

    // First-time setup.
    SetupUnavailable => "SETUP_UNAVAILABLE",
    SetupRateLimited => "SETUP_RATE_LIMITED",
    SetupComplete => "SETUP_COMPLETE",
    SetupCodeRequired => "SETUP_CODE_REQUIRED",
    SetupLocalOnly => "SETUP_LOCAL_ONLY",
    InvalidSetup => "INVALID_SETUP",
    InvalidBindAddress => "INVALID_BIND_ADDRESS",
    InvalidTrustedNetworks => "INVALID_TRUSTED_NETWORKS",
    EnvPinned => "ENV_PINNED",
    SetupHashFailed => "SETUP_HASH_FAILED",
    SetupSaveFailed => "SETUP_SAVE_FAILED",

    // The MCP tools' errors, as `code` beside a `ToolReason`.
    //
    // A result past the tool's byte cap.
    PayloadTooLarge => "PAYLOAD_TOO_LARGE",
    // A value the tool cannot use, other than an argument's shape.
    BadUserInput => "BAD_USER_INPUT",
    // A GraphQL error that carries no code of its own.
    McpGraphqlError => "MCP_GRAPHQL_ERROR",

    // A script run's token asked for more than its run may read.
    NotAllowedForScriptRun => "NOT_ALLOWED_FOR_SCRIPT_RUN",

    // As many announces wait as are taken at once.
    AnnouncesFull => "ANNOUNCES_FULL",

    // What the database has no room for.
    StorageFull => "STORAGE_FULL",
    // A list's cursor that is no cursor, or whose place is gone.
    CursorInvalid => "CURSOR_INVALID",
    CursorExpired => "CURSOR_EXPIRED",
    // More ids than one batch may name.
    BatchTooLarge => "BATCH_TOO_LARGE",
    // A name another of its kind has.
    NameTaken => "NAME_TAKEN",
    // The server is starting and cannot answer yet.
    TorrentsLoading => "TORRENTS_LOADING",
    TorrentsUnavailable => "TORRENTS_UNAVAILABLE",

    // Adding a job.
    //
    // A pipeline or torrent client that does not take the add.
    Refused => "REFUSED",
    Duplicate => "DUPLICATE",
    DuplicateBlocked => "DUPLICATE_BLOCKED",
    IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
    NoNetwork => "NO_NETWORK",
    Parked => "PARKED",
    // The URL an add names could not be fetched.
    FetchFailed => "FETCH_FAILED",
    FeedUnreadable => "FEED_UNREADABLE",
    SchedulerError => "SCHEDULER_ERROR",

    // Renaming a torrent's files.
    InvalidName => "INVALID_NAME",
    NoSuchPath => "NO_SUCH_PATH",
    PaddingFile => "PADDING_FILE",
    LinkedPath => "LINKED_PATH",
    NoRootFolder => "NO_ROOT_FOLDER",
    SharedFile => "SHARED_FILE",
    RenameFailed => "RENAME_FAILED",

    // A news server's probe.
    TlsNameMismatch => "TLS_NAME_MISMATCH",
    ServerTestFailed => "SERVER_TEST_FAILED",

    // Access and network settings.
    AuthBusy => "AUTH_BUSY",
    StrictSecurity => "STRICT_SECURITY",
    LegacyNetworkAccess => "LEGACY_NETWORK_ACCESS",
    AuthenticatedNetworkAccess => "AUTHENTICATED_NETWORK_ACCESS",
    InvalidNetworkPolicy => "INVALID_NETWORK_POLICY",
    InvalidTrustedProxies => "INVALID_TRUSTED_PROXIES",
    DuplicateTrustedProxy => "DUPLICATE_TRUSTED_PROXY",
    DuplicateTrustedNetwork => "DUPLICATE_TRUSTED_NETWORK",
    OauthClientUnknown => "OAUTH_CLIENT_UNKNOWN",
    OauthRedirectMismatch => "OAUTH_REDIRECT_MISMATCH",

    // Scripts, their secrets and their runs.
    ScriptsNotOffered => "SCRIPTS_NOT_OFFERED",
    ScriptHeaderInvalid => "SCRIPT_HEADER_INVALID",
    ScriptFolderInsideState => "SCRIPT_FOLDER_INSIDE_STATE",
    ScriptTestBusy => "SCRIPT_TEST_BUSY",
    SecretInUse => "SECRET_IN_USE",
    SandboxRequiredButOff => "SANDBOX_REQUIRED_BUT_OFF",
    NotAllowedForTrigger => "NOT_ALLOWED_FOR_TRIGGER",
    NotAScriptRun => "NOT_A_SCRIPT_RUN",
    ScriptRunEnded => "SCRIPT_RUN_ENDED",

    // The toolchains scripts run with.
    ScriptRuntimeUnsupported => "SCRIPT_RUNTIME_UNSUPPORTED",
    ScriptRuntimeNotInContainer => "SCRIPT_RUNTIME_NOT_IN_CONTAINER",
    ScriptRuntimeUnavailable => "SCRIPT_RUNTIME_UNAVAILABLE",
    ScriptRuntimeBusy => "SCRIPT_RUNTIME_BUSY",
    ScriptRuntimeAlreadyInstalled => "SCRIPT_RUNTIME_ALREADY_INSTALLED",
    ScriptRuntimeNotInstalled => "SCRIPT_RUNTIME_NOT_INSTALLED",
    ScriptRuntimeVersionInvalid => "SCRIPT_RUNTIME_VERSION_INVALID",
    ScriptRuntimeVersionNotReported => "SCRIPT_RUNTIME_VERSION_NOT_REPORTED",
    ScriptRuntimeLineNotOffered => "SCRIPT_RUNTIME_LINE_NOT_OFFERED",
    ScriptRuntimeDiskFailed => "SCRIPT_RUNTIME_DISK_FAILED",

    // The I2P starter list and what the router stores.
    I2pListFetch => "I2P_LIST_FETCH",
    I2pListNotPublished => "I2P_LIST_NOT_PUBLISHED",
    I2pListStatus => "I2P_LIST_STATUS",
    I2pListSignature => "I2P_LIST_SIGNATURE",
    I2pListOlder => "I2P_LIST_OLDER",
    I2pStorage => "I2P_STORAGE",

    // The confirmations kept dismissed.
    //
    // An id that is empty, too long, or holds a character other than `a-z`,
    // `0-9`, `.` and `-`.
    ConfirmationIdInvalid => "CONFIRMATION_ID_INVALID",
    // A new id past the most kept.
    ConfirmationsFull => "CONFIRMATIONS_FULL",
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use weaver_server_core::posting::store::PostingCode;

    use super::*;

    // Every code of `RefusalCode`'s own, as released. A code is only ever
    // added: a released one is never changed or taken out.
    const RELEASED: &[&str] = &[
        "INVALID_API_KEY",
        "AUTHENTICATION_REQUIRED",
        "BROWSER_VERIFICATION_REQUIRED",
        "FORBIDDEN",
        "REQUEST_TOO_LARGE",
        "MCP_DISABLED",
        "MCP_ORIGIN_NOT_ALLOWED",
        "MCP_API_KEY_REQUIRED",
        "MCP_API_KEY_INVALID",
        "MCP_REQUEST_TOO_LARGE",
        "MCP_REQUEST_BODY_UNREADABLE",
        "NOT_FOUND",
        "INVALID_INPUT",
        "CONFLICT",
        "UPLOAD_TOO_LARGE",
        "RATE_LIMITED",
        "REAUTH_REQUIRED",
        "INTERNAL",
        "INVALID_BROWSER_REQUEST",
        "INVALID_PROXY_PROTOCOL",
        "LOGIN_NOT_ENABLED",
        "PASSWORD_LOGIN_DISABLED",
        "INVALID_PASSWORD",
        "ONE_TIME_CODE_REQUIRED",
        "PASSKEY_REQUEST_INVALID",
        "SESSION_REVOCATION_FAILED",
        "SETUP_UNAVAILABLE",
        "SETUP_RATE_LIMITED",
        "SETUP_COMPLETE",
        "SETUP_CODE_REQUIRED",
        "SETUP_LOCAL_ONLY",
        "INVALID_SETUP",
        "INVALID_BIND_ADDRESS",
        "INVALID_TRUSTED_NETWORKS",
        "ENV_PINNED",
        "SETUP_HASH_FAILED",
        "SETUP_SAVE_FAILED",
        "PAYLOAD_TOO_LARGE",
        "BAD_USER_INPUT",
        "MCP_GRAPHQL_ERROR",
        "NOT_ALLOWED_FOR_SCRIPT_RUN",
        "ANNOUNCES_FULL",
        "STORAGE_FULL",
        "CURSOR_INVALID",
        "CURSOR_EXPIRED",
        "BATCH_TOO_LARGE",
        "NAME_TAKEN",
        "TORRENTS_LOADING",
        "TORRENTS_UNAVAILABLE",
        "REFUSED",
        "DUPLICATE",
        "DUPLICATE_BLOCKED",
        "IDEMPOTENCY_CONFLICT",
        "NO_NETWORK",
        "PARKED",
        "FETCH_FAILED",
        "FEED_UNREADABLE",
        "SCHEDULER_ERROR",
        "INVALID_NAME",
        "NO_SUCH_PATH",
        "PADDING_FILE",
        "LINKED_PATH",
        "NO_ROOT_FOLDER",
        "SHARED_FILE",
        "RENAME_FAILED",
        "TLS_NAME_MISMATCH",
        "SERVER_TEST_FAILED",
        "AUTH_BUSY",
        "STRICT_SECURITY",
        "LEGACY_NETWORK_ACCESS",
        "AUTHENTICATED_NETWORK_ACCESS",
        "INVALID_NETWORK_POLICY",
        "INVALID_TRUSTED_PROXIES",
        "DUPLICATE_TRUSTED_PROXY",
        "DUPLICATE_TRUSTED_NETWORK",
        "OAUTH_CLIENT_UNKNOWN",
        "OAUTH_REDIRECT_MISMATCH",
        "SCRIPTS_NOT_OFFERED",
        "SCRIPT_HEADER_INVALID",
        "SCRIPT_FOLDER_INSIDE_STATE",
        "SCRIPT_TEST_BUSY",
        "SECRET_IN_USE",
        "SANDBOX_REQUIRED_BUT_OFF",
        "NOT_ALLOWED_FOR_TRIGGER",
        "NOT_A_SCRIPT_RUN",
        "SCRIPT_RUN_ENDED",
        "SCRIPT_RUNTIME_UNSUPPORTED",
        "SCRIPT_RUNTIME_NOT_IN_CONTAINER",
        "SCRIPT_RUNTIME_UNAVAILABLE",
        "SCRIPT_RUNTIME_BUSY",
        "SCRIPT_RUNTIME_ALREADY_INSTALLED",
        "SCRIPT_RUNTIME_NOT_INSTALLED",
        "SCRIPT_RUNTIME_VERSION_INVALID",
        "SCRIPT_RUNTIME_VERSION_NOT_REPORTED",
        "SCRIPT_RUNTIME_LINE_NOT_OFFERED",
        "SCRIPT_RUNTIME_DISK_FAILED",
        "I2P_LIST_FETCH",
        "I2P_LIST_NOT_PUBLISHED",
        "I2P_LIST_STATUS",
        "I2P_LIST_SIGNATURE",
        "I2P_LIST_OLDER",
        "I2P_STORAGE",
        "CONFIRMATION_ID_INVALID",
        "CONFIRMATIONS_FULL",
    ];

    #[test]
    fn every_code_is_unique_and_as_released() {
        let codes: Vec<&str> = RefusalCode::OWN.iter().map(|code| code.as_str()).collect();
        assert_eq!(codes, RELEASED);
        assert_eq!(codes.iter().collect::<BTreeSet<_>>().len(), codes.len());
    }

    // A family's code is its own: none repeats one of `RefusalCode`'s, but
    // `INTERNAL`, which means a fault everywhere.
    #[test]
    fn no_family_repeats_a_code() {
        let families = (RuleErrorCode::ALL
            .iter()
            .map(|code| RefusalCode::Rule(*code)))
        .chain(
            ClientConfigCode::ALL
                .iter()
                .map(|code| RefusalCode::ClientConfig(*code)),
        )
        .chain(
            TorrentCode::ALL
                .iter()
                .map(|code| RefusalCode::Torrent(*code)),
        )
        .chain(
            PostingCode::ALL
                .iter()
                .map(|code| RefusalCode::Posting(PostingRefusalCode::Job(*code))),
        );
        let mut seen: BTreeSet<&str> = RELEASED.iter().copied().collect();
        for code in families {
            assert!(
                seen.insert(code.as_str()),
                "{} is given twice",
                code.as_str()
            );
        }
    }

    #[test]
    fn a_carried_code_is_the_refusals() {
        let refusal = Refusal::from(weaver_server_core::proxies::NetworkRefusal::PoolGone);
        assert_eq!(RefusalCode::from(&refusal).as_str(), "POOL_NOT_FOUND");
    }
}
