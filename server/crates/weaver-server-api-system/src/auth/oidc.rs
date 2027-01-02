// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::resolver_utils::enum_value;
use graphql_turbo::{
    Context, Enum, Error, ErrorExtensions, InputObject, MaybeUndefined, Result, SimpleObject,
};
use weaver_server_core::Database;
use weaver_server_core::auth::oidc_reason::oidc_code;
use weaver_server_core::auth::oidc_sign_in::{
    CaChange, OidcSignIn, ProviderDraft, ProviderRefusal, ProviderStep, failed_step,
};
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::auth::{OidcProviderQueries, Secret, SignInMethod, StoredOidcProvider};

use weaver_server_api_core::auth::{CallerIdentity, graphql_error, internal_error, not_found};
use weaver_server_api_core::observability::{spawn_blocking_with, state_code, state_error};
use weaver_server_api_core::refusal_code::OidcCode;

/// Signing in with an OpenID Connect provider.
#[derive(Debug, Clone, SimpleObject)]
pub struct OidcSettings {
    /// The saved provider; null when there is none.
    pub provider: Option<OidcProviderSettings>,
}

/// The saved sign-in provider. Its client secret is never returned.
#[derive(Debug, Clone, SimpleObject)]
pub struct OidcProviderSettings {
    pub display_name: String,
    pub issuer: String,
    pub client_id: String,
    pub has_client_secret: bool,
    /// Scopes asked for besides `openid profile email`, and `groups` where the
    /// provider lists it.
    pub extra_scopes: Vec<String>,
    /// The claim that lists the account's groups.
    pub groups_claim: String,
    /// A group the account must be in to sign in.
    pub required_group: Option<String>,
    /// The only account (`sub`) that may sign in.
    pub allowed_subject: Option<String>,
    /// Whether the provider's certificate is checked against an extra
    /// certificate authority as well.
    pub has_ca_certificate: bool,
    pub enabled: bool,
    /// Whether the provider is the only way to sign in.
    pub password_login_disabled: bool,
}

/// The sign-in provider to save or test.
#[derive(Clone, InputObject)]
pub struct OidcProviderInput {
    pub display_name: String,
    pub issuer: String,
    pub client_id: String,
    /// Leave out to keep the saved one.
    pub client_secret: Option<String>,
    #[graphql(default)]
    pub extra_scopes: Vec<String>,
    #[graphql(default = "groups")]
    pub groups_claim: String,
    pub required_group: Option<String>,
    pub allowed_subject: Option<String>,
    /// PEM certificates. Leave out to keep the saved ones; null removes them.
    pub ca_certificate: MaybeUndefined<String>,
    pub enabled: bool,
    #[graphql(default)]
    pub password_login_disabled: bool,
}

/// What a check of the sign-in provider stopped at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum OidcProviderStep {
    /// A setting is missing or not usable.
    Settings,
    /// The provider did not answer.
    Unreachable,
    /// The provider did not answer in time.
    Timeout,
    /// The provider's certificate was refused.
    Tls,
    /// The provider's address is private and those are not allowed.
    AddressRefused,
    /// The discovery document was not usable.
    Discovery,
    /// The discovery document names another issuer.
    IssuerMismatch,
    /// The signing keys were not usable.
    Keys,
}

macro_rules! test_reasons {
    ($($name:ident => $code:tt,)+) => {
        /// Why a check of the sign-in provider stopped. Each value is the code
        /// a refused save of the same settings answers with.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
        pub enum OidcProviderTestReason {
            /// The display name is missing or too long.
            #[graphql(name = "OIDC_NAME_INVALID")]
            NameInvalid,
            /// A setting is too long.
            #[graphql(name = "OIDC_SETTING_TOO_LONG")]
            SettingTooLong,
            /// Enabling the provider needs an allowed account or a required
            /// group.
            #[graphql(name = "OIDC_GATE_REQUIRED")]
            GateRequired,
            /// Password sign-in goes off only from a sign-in with the
            /// provider.
            #[graphql(name = "OIDC_SESSION_REQUIRED")]
            SessionRequired,
            $(#[graphql(name = $code)] $name,)+
        }

        impl From<OidcCode> for OidcProviderTestReason {
            fn from(code: OidcCode) -> Self {
                match code {
                    $(OidcCode::$name => Self::$name,)+
                }
            }
        }
    };
}

test_reasons! {
    IssuerInvalid => "OIDC_ISSUER_INVALID",
    ClientIdInvalid => "OAUTH_CLIENT_ID_INVALID",
    ClientSecretInvalid => "OAUTH_CLIENT_SECRET_INVALID",
    RedirectUriInvalid => "OAUTH_REDIRECT_URI_INVALID",
    ScopeInvalid => "OAUTH_SCOPE_INVALID",
    GroupsClaimNameInvalid => "OIDC_GROUPS_CLAIM_NAME_INVALID",
    CaCertificateInvalid => "OAUTH_CA_CERTIFICATE_INVALID",
    ProviderUnreachable => "OAUTH_PROVIDER_UNREACHABLE",
    ProviderTimeout => "OAUTH_PROVIDER_TIMEOUT",
    ProviderTls => "OAUTH_PROVIDER_TLS",
    ProviderAddressRefused => "OAUTH_PROVIDER_ADDRESS_REFUSED",
    ProviderUnavailable => "OAUTH_PROVIDER_UNAVAILABLE",
    ProviderHttpStatus => "OAUTH_PROVIDER_HTTP_STATUS",
    ResponseTooLarge => "OAUTH_RESPONSE_TOO_LARGE",
    ResponseMalformed => "OAUTH_RESPONSE_MALFORMED",
    DiscoveryInvalid => "OIDC_DISCOVERY_INVALID",
    DiscoveryIssuerMismatch => "OIDC_DISCOVERY_ISSUER_MISMATCH",
    DiscoveryUnsupported => "OIDC_DISCOVERY_UNSUPPORTED",
    JwksInvalid => "OIDC_JWKS_INVALID",
    KeyUnknown => "OIDC_KEY_UNKNOWN",
    CallbackMalformed => "OAUTH_CALLBACK_MALFORMED",
    StateMismatch => "OAUTH_STATE_MISMATCH",
    IssuerParameterMissing => "OAUTH_ISS_PARAMETER_MISSING",
    IssuerParameterMismatch => "OAUTH_ISS_PARAMETER_MISMATCH",
    AuthorizationRefused => "OAUTH_AUTHORIZATION_REFUSED",
    TokenRequestRefused => "OAUTH_TOKEN_REQUEST_REFUSED",
    TokenResponseInvalid => "OAUTH_TOKEN_RESPONSE_INVALID",
    TokenMalformed => "OIDC_TOKEN_MALFORMED",
    TokenHeaderUnsupported => "OIDC_TOKEN_HEADER_UNSUPPORTED",
    TokenTypeRejected => "OIDC_TOKEN_TYPE_REJECTED",
    TokenAlgorithmRejected => "OIDC_TOKEN_ALGORITHM_REJECTED",
    TokenSignatureInvalid => "OIDC_TOKEN_SIGNATURE_INVALID",
    TokenIssuerMismatch => "OIDC_TOKEN_ISSUER_MISMATCH",
    TokenAudienceMismatch => "OIDC_TOKEN_AUDIENCE_MISMATCH",
    TokenAzpMismatch => "OIDC_TOKEN_AZP_MISMATCH",
    TokenExpired => "OIDC_TOKEN_EXPIRED",
    TokenNotYetValid => "OIDC_TOKEN_NOT_YET_VALID",
    TokenTooOld => "OIDC_TOKEN_TOO_OLD",
    TokenClaimMissing => "OIDC_TOKEN_CLAIM_MISSING",
    TokenClaimInvalid => "OIDC_TOKEN_CLAIM_INVALID",
    NonceMismatch => "OIDC_NONCE_MISMATCH",
    AtHashMismatch => "OIDC_AT_HASH_MISMATCH",
    UserInfoSubjectMismatch => "OIDC_USERINFO_SUBJECT_MISMATCH",
    UserInfoFormatUnsupported => "OIDC_USERINFO_FORMAT_UNSUPPORTED",
    LogoutTokenEventMissing => "OIDC_LOGOUT_TOKEN_EVENT_MISSING",
    LogoutTokenNoncePresent => "OIDC_LOGOUT_TOKEN_NONCE_PRESENT",
    LogoutTokenSubjectMissing => "OIDC_LOGOUT_TOKEN_SUBJECT_MISSING",
    LogoutTokenSessionOnly => "OIDC_LOGOUT_TOKEN_SESSION_ONLY",
    LogoutTokenRepeated => "OIDC_LOGOUT_TOKEN_REPEATED",
    RandomUnavailable => "OAUTH_RANDOM_UNAVAILABLE",
}

impl OidcProviderTestReason {
    /// None for a fault of this server's own, which is an error and not an
    /// answer.
    fn of(refusal: &ProviderRefusal) -> Option<Self> {
        match refusal {
            ProviderRefusal::NameInvalid => Some(Self::NameInvalid),
            ProviderRefusal::TooLong(_) => Some(Self::SettingTooLong),
            ProviderRefusal::GateRequired => Some(Self::GateRequired),
            ProviderRefusal::ProviderSessionRequired => Some(Self::SessionRequired),
            ProviderRefusal::Provider(error) => Some(oidc_code(error.reason()).into()),
            ProviderRefusal::Storage(_) | ProviderRefusal::Stopped => None,
        }
    }
}

/// The answer to a check of the sign-in provider.
#[derive(Debug, Clone, SimpleObject)]
pub struct OidcProviderTest {
    pub ok: bool,
    /// Where the check stopped; null when it passed.
    pub step: Option<OidcProviderStep>,
    /// Why the check stopped; null when it passed.
    pub reason: Option<OidcProviderTestReason>,
    /// The reason's stable code; null when the check passed.
    #[graphql(deprecation = "Use reason.")]
    pub code: Option<String>,
    pub message: Option<String>,
}

impl From<ProviderStep> for OidcProviderStep {
    fn from(step: ProviderStep) -> Self {
        match step {
            ProviderStep::Settings => Self::Settings,
            ProviderStep::Unreachable => Self::Unreachable,
            ProviderStep::Timeout => Self::Timeout,
            ProviderStep::Tls => Self::Tls,
            ProviderStep::AddressRefused => Self::AddressRefused,
            ProviderStep::Discovery => Self::Discovery,
            ProviderStep::IssuerMismatch => Self::IssuerMismatch,
            ProviderStep::Keys => Self::Keys,
        }
    }
}

impl From<StoredOidcProvider> for OidcProviderSettings {
    fn from(stored: StoredOidcProvider) -> Self {
        Self {
            display_name: stored.display_name,
            issuer: stored.issuer,
            client_id: stored.client_id,
            has_client_secret: !stored.client_secret.is_empty(),
            extra_scopes: stored
                .extra_scopes
                .split_whitespace()
                .map(str::to_owned)
                .collect(),
            groups_claim: stored.groups_claim,
            required_group: stored.required_group,
            allowed_subject: stored.allowed_subject,
            has_ca_certificate: stored.ca_pem.is_some(),
            enabled: stored.enabled,
            password_login_disabled: stored.password_login_disabled,
        }
    }
}

impl From<OidcProviderInput> for ProviderDraft {
    fn from(input: OidcProviderInput) -> Self {
        Self {
            display_name: input.display_name,
            issuer: input.issuer,
            client_id: input.client_id,
            client_secret: input.client_secret.map(Secret::new),
            extra_scopes: input.extra_scopes.join(" "),
            groups_claim: input.groups_claim,
            required_group: input.required_group,
            allowed_subject: input.allowed_subject,
            ca_pem: match input.ca_certificate {
                MaybeUndefined::Undefined => CaChange::Keep,
                MaybeUndefined::Null => CaChange::Clear,
                MaybeUndefined::Value(pem) => CaChange::Set(pem),
            },
            enabled: input.enabled,
            password_login_disabled: input.password_login_disabled,
        }
    }
}

pub(crate) async fn settings(ctx: &Context<'_>) -> Result<OidcSettings> {
    let db = ctx.data::<Database>()?.clone();
    let stored = spawn_blocking_with(move || db.oidc_provider(), state_error).await?;
    Ok(OidcSettings {
        provider: stored.map(Into::into),
    })
}

pub(crate) async fn save(ctx: &Context<'_>, input: OidcProviderInput) -> Result<OidcSettings> {
    let db = ctx.data::<Database>()?;
    let by = caller_sign_in(ctx).await?;
    let saved = service(ctx)?
        .save(db, input.into(), by)
        .await
        .map_err(refusal)?;
    Ok(OidcSettings {
        provider: Some(saved.into()),
    })
}

pub(crate) async fn test(ctx: &Context<'_>, input: OidcProviderInput) -> Result<OidcProviderTest> {
    match service(ctx)?
        .test(ctx.data::<Database>()?, input.into())
        .await
    {
        Ok(()) => Ok(OidcProviderTest {
            ok: true,
            step: None,
            reason: None,
            code: None,
            message: None,
        }),
        Err(error) => match OidcProviderTestReason::of(&error) {
            None => Err(refusal(error)),
            Some(reason) => Ok(OidcProviderTest {
                ok: false,
                step: Some(step(&error)),
                reason: Some(reason),
                code: Some(error.code().as_str().to_owned()),
                message: Some(error.to_string()),
            }),
        },
    }
}

pub(crate) async fn delete(ctx: &Context<'_>) -> Result<bool> {
    service(ctx)?
        .delete(ctx.data::<Database>()?)
        .await
        .map_err(refusal)
}

// Where the browser goes to link the operator's account, under the base URL.
pub(crate) async fn start_subject_link(ctx: &Context<'_>) -> Result<String> {
    let db = ctx.data::<Database>()?.clone();
    if spawn_blocking_with(move || db.oidc_provider(), state_error)
        .await?
        .is_none()
    {
        return Err(not_found("no sign-in provider is saved"));
    }
    Ok("/auth/oidc/start?link=1".to_owned())
}

fn service<'a>(ctx: &Context<'a>) -> Result<&'a OidcSignIn> {
    ctx.data::<OidcSignIn>()
        .map_err(|_| internal_error("provider sign-in is not available"))
}

// How the caller's own browser session was signed in; `None` for a caller
// that has no session.
async fn caller_sign_in(ctx: &Context<'_>) -> Result<Option<SignInMethod>> {
    let hash = match ctx.data_opt::<CallerIdentity>() {
        Some(CallerIdentity::Jwt(hash)) => hash,
        Some(CallerIdentity::Device) => return Ok(Some(SignInMethod::Device)),
        Some(CallerIdentity::PairedDevice(_)) => return Ok(Some(SignInMethod::Paired)),
        Some(
            CallerIdentity::Local(_)
            | CallerIdentity::ApiKey(_)
            | CallerIdentity::ScriptRun(_)
            | CallerIdentity::OauthGrant(_),
        )
        | None => return Ok(None),
    };
    let token_hash = hex::encode(hash);
    let now = service(ctx)?.now();
    let db = ctx.data::<Database>()?.clone();
    let session = spawn_blocking_with(
        move || db.get_active_browser_session(&token_hash, now),
        state_error,
    )
    .await?;
    Ok(session.map(|session| session.sign_in))
}

fn step(refusal: &ProviderRefusal) -> OidcProviderStep {
    match refusal {
        ProviderRefusal::Provider(error) => failed_step(error).into(),
        ProviderRefusal::NameInvalid
        | ProviderRefusal::TooLong(_)
        | ProviderRefusal::GateRequired
        | ProviderRefusal::ProviderSessionRequired
        | ProviderRefusal::Storage(_)
        | ProviderRefusal::Stopped => OidcProviderStep::Settings,
    }
}

fn refusal(refusal: ProviderRefusal) -> Error {
    match refusal {
        ProviderRefusal::Storage(error) => graphql_error(state_code(&error), error.to_string()),
        ProviderRefusal::Stopped => internal_error(refusal.to_string()),
        ProviderRefusal::Provider(_) => graphql_error(refusal.code(), refusal.to_string())
            .extend_with(|_, extensions| {
                extensions.set("step", enum_value(step(&refusal)));
            }),
        ProviderRefusal::NameInvalid
        | ProviderRefusal::TooLong(_)
        | ProviderRefusal::GateRequired
        | ProviderRefusal::ProviderSessionRequired => {
            graphql_error(refusal.code(), refusal.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_api_core::refusal_code::ProviderRefusalCode;
    use weaver_server_core::auth::oidc_sign_in::DraftField;

    // A client reads the reason of a test and the code of a refused save with
    // one table.
    #[test]
    fn every_reason_of_a_test_is_named_as_its_code() {
        for &code in OidcCode::ALL {
            assert_eq!(
                enum_value(OidcProviderTestReason::from(code)).to_string(),
                code.as_str()
            );
        }
        for (refusal, code) in [
            (
                ProviderRefusal::NameInvalid,
                ProviderRefusalCode::NameInvalid,
            ),
            (
                ProviderRefusal::TooLong(DraftField::Issuer),
                ProviderRefusalCode::SettingTooLong,
            ),
            (
                ProviderRefusal::GateRequired,
                ProviderRefusalCode::GateRequired,
            ),
            (
                ProviderRefusal::ProviderSessionRequired,
                ProviderRefusalCode::SessionRequired,
            ),
        ] {
            let reason = OidcProviderTestReason::of(&refusal).unwrap();
            assert_eq!(enum_value(reason).to_string(), code.as_str());
            assert_eq!(refusal.code().as_str(), code.as_str());
        }
        assert_eq!(OidcProviderTestReason::of(&ProviderRefusal::Stopped), None);
    }
}
