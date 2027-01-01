// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod api_keys;
pub mod browsing_login;
pub mod clock;
pub mod model;
pub mod oauth;
pub mod oidc;
pub mod one_time_codes;
pub mod paired_devices;
pub mod passkeys;
pub mod password;
pub mod repository;
pub mod service;
pub mod signing;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use api_keys::{ApiKeyAuthRow, ApiKeyRow};
pub use browsing_login::{
    BROWSING_PASSWORD_CHARS, new_browsing_password, new_browsing_username, new_site_pass,
};
pub use model::{ApiKeyCache, CachedLoginAuth, CallerScope, LoginAuthCache};
pub use oauth::{
    AccessGrant, CodeRefusal, ConnectedApp, DEAD_GRANT_BATCH, MAX_UNLINKED_CLIENTS, NewClient,
    NewCode, NewTokenPair, OauthQueries, OauthScope, PresentedCode, PresentedToken, RefreshRefusal,
    RevocationOutcome, StoredClient, UNLINKED_CLIENT_TTL_SECS,
};
pub use oidc::{
    MAX_CA_PEM_BYTES, OidcProviderNames, OidcProviderQueries, OidcSignInPage, StoredOidcProvider,
};
pub use one_time_codes::{
    CodeCheck, Enrolment, OneTimeCodeError, OneTimeCodeRefusal, OneTimeCodes, OneTimeCodesOn,
};
pub use paired_devices::{
    DevicePlatform, LAST_SEEN_INTERVAL_SECS, MAX_PAIRED_DEVICES, PairedDevice, PairedDeviceQueries,
};
pub use passkeys::{PasskeyError, PasskeyRefusal, Passkeys, StoredPasskey};
pub use password::{
    MIN_PASSWORD_CHARS, PasswordError, check_password_length, hash_password, verify_password,
};
pub use repository::{AuthCredentials, BrowserSession, SignInMethod, SignInProof};
pub use service::{
    Claims, JWT_TTL_SECS, JwtError, SETUP_CODE_ALPHABET, SETUP_CODE_LENGTH, SETUP_CODE_MARKER,
    create_jwt, derive_browser_csrf_token, find_setup_code, generate_api_key,
    generate_browser_session_secret, generate_setup_code, hash_api_key, is_setup_code,
    normalize_setup_code, verify_api_key_hash, verify_jwt,
};
pub use signing::{SigningKeyError, SigningKeys};
