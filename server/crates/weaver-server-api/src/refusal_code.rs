// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stable codes an HTTP refusal sends as `code` beside `error`, and a
// GraphQL error in `extensions.code`. Machine
// clients match the code, never the sentence or the HTTP status alone. A
// released code is API: the sentence may be reworded, but a code is never
// renamed, reused or repurposed.

use weaver_server_core::Protocol;
use weaver_server_core::auth::oidc_reason::SignInReason;
use weaver_server_core::auth::{OneTimeCodeRefusal, PasskeyRefusal};
use weaver_server_disk::operations::disk::Unanswered;

macro_rules! refusal_codes {
    ($($(#[$meta:meta])* $name:ident => $code:literal,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum RefusalCode {
            $($(#[$meta])* $name,)+
            // Refusals that carry codes of their own, under those codes.
            Passkey(PasskeyRefusal),
            OneTimeCode(OneTimeCodeRefusal),
            SignIn(SignInReason),
            // The protocol is turned off.
            Disabled(Protocol),
            // The storage gave a read no answer.
            Unanswered(Unanswered),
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
                    Self::Unanswered(unanswered) => unanswered.code(),
                    Self::Disabled(protocol) => protocol.names().disabled_code.as_str(),
                }
            }
        }

        impl From<RefusalCode> for &'static str {
            fn from(code: RefusalCode) -> Self {
                code.as_str()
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
}
