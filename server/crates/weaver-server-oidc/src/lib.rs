// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The OpenID Connect sign-in protocol: PKCE, the authorization code client,
// discovery, keys, ID token and logout token checks, UserInfo and the groups
// claim.
//
// The crate returns verified facts. It decides nothing about sessions or who
// may sign in, keeps no sign-in state, and opens no connection: every request
// goes through the caller's `OidcHttp`. Secrets and tokens never appear in
// errors or `Debug` output.

pub mod claims;
pub mod client;
pub mod error;
pub mod http;
pub mod keys;
pub mod metadata;
pub mod pkce;
pub mod provider;
pub mod secret;
pub mod token;

pub use error::{Endpoint, OidcError, ProviderErrorCode, Reason};
pub use http::{OidcHttp, OidcRequest, OidcResponse, RequestBody, TransportError};
pub use pkce::{OsRandom, RandomSource, RandomUnavailable};
pub use provider::{
    GroupsUse, OidcProvider, PendingSignIn, ProviderSettings, SignInStart, VerifiedIdentity,
};
pub use secret::Secret;
