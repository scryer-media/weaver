// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Signing in with the saved OpenID Connect provider: the sign-ins under way,
// who may sign in, the provider's logout notices, and saving the provider.
//
// The caller creates the browser session. Sign-ins under way, the provider's
// documents and seen logout notices are held in memory only, all bounded.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use weaver_server_auth::auth::clock::unix;
pub use weaver_server_auth::auth::clock::{Clock, SystemClock};
use weaver_server_composition::proxies::ProxyRuntime;
use weaver_server_composition::sign_in::{RoutedOidcHttp, UnreadableCertificates};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_oidc::claims::{GroupsClaim, GroupsClaimName, MAX_GROUP_LEN};
use weaver_server_oidc::pkce::random_urlsafe;
use weaver_server_oidc::{
    Endpoint, GroupsUse, OidcError, OidcHttp, OidcProvider, OsRandom, PendingSignIn,
    ProviderSettings, RandomSource, Reason, Secret,
};

use super::oidc_reason::SignInReason;
use super::repository::AuthRepositoryQueries;
use super::{
    MAX_CA_PEM_BYTES, OidcProviderQueries, SignInMethod, StoredOidcProvider, hash_api_key,
};

// How long a started sign-in may take, in seconds.
pub const FLOW_TTL_SECS: i64 = 10 * 60;
// The most sign-ins under way; one more drops the oldest.
pub const MAX_FLOWS: usize = 64;
// The most logout notices remembered. Each is a notice the provider signed,
// kept a few minutes.
const MAX_LOGOUT_IDS: usize = 1024;
const FLOW_COOKIE_BYTES: usize = 32;

const MAX_NAME_CHARS: usize = 64;
const MAX_ISSUER_BYTES: usize = 2048;
const MAX_SECRET_BYTES: usize = 4096;
const MAX_SCOPES_BYTES: usize = 1024;
const MAX_SUBJECT_BYTES: usize = 255;

// Opens the way to the provider, trusting `ca_pem` on top of the host's
// authorities.
pub trait ProviderConnector: Send + Sync {
    fn connect(&self, ca_pem: Option<&str>) -> Result<Arc<dyn OidcHttp>, OidcError>;
}

// Reaches the provider over the route saved for sign-in.
struct RoutedConnector(Arc<ProxyRuntime>);

impl ProviderConnector for RoutedConnector {
    fn connect(&self, ca_pem: Option<&str>) -> Result<Arc<dyn OidcHttp>, OidcError> {
        RoutedOidcHttp::new(Arc::clone(&self.0), ca_pem)
            .map(|http| Arc::new(http) as Arc<dyn OidcHttp>)
            .map_err(|UnreadableCertificates| OidcError::CaCertificateInvalid)
    }
}

// What a sign-in is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlowMode {
    // Sign this browser in.
    SignIn,
    // Store the account as the allowed one, for the signed-in browser whose
    // session has this token hash.
    Link { session: String },
}

// What the browser gets when a sign-in starts.
pub struct Started {
    // The provider's sign-in address.
    pub url: String,
    // Ties the browser to its sign-in.
    pub cookie: Secret,
}

// A sign-in taken out by its callback. It cannot be taken twice.
pub struct TakenFlow {
    pub mode: FlowMode,
    // The browser origin the sign-in started from.
    pub origin: String,
    // Where in this server to go afterwards.
    pub return_to: String,
    pending: PendingSignIn,
    link: Arc<Link>,
}

// Whom a completed sign-in let in. `mode` decides what it did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Completed {
    // The account the provider calls `subject` may sign in; the caller creates
    // its session.
    SignedIn { subject: String },
    // The account is now the allowed one.
    Linked,
}

struct Flow {
    cookie: Secret,
    started_at: i64,
    mode: FlowMode,
    origin: String,
    return_to: String,
    pending: PendingSignIn,
    link: Arc<Link>,
}

// One provider with the way to it, kept while its settings stay as they are.
struct Link {
    settings: StoredOidcProvider,
    provider: OidcProvider,
    http: Arc<dyn OidcHttp>,
}

impl Link {
    fn serves(&self, stored: &StoredOidcProvider) -> bool {
        let held = &self.settings;
        held.issuer == stored.issuer
            && held.client_id == stored.client_id
            && held.client_secret.matches(stored.client_secret.expose())
            && held.extra_scopes == stored.extra_scopes
            && held.groups_claim == stored.groups_claim
            && held.ca_pem == stored.ca_pem
    }
}

struct Inner {
    connector: Box<dyn ProviderConnector>,
    clock: Box<dyn Clock>,
    random: Box<dyn RandomSource>,
    // Oldest first.
    flows: Mutex<VecDeque<Flow>>,
    link: Mutex<Option<Arc<Link>>>,
    // Seen logout notices, each until it could no longer be accepted.
    logout_ids: Mutex<HashMap<[u8; 32], i64>>,
    // One settings change at a time.
    saving: tokio::sync::Mutex<()>,
}

#[derive(Clone)]
pub struct OidcSignIn(Arc<Inner>);

impl std::fmt::Debug for OidcSignIn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcSignIn").finish_non_exhaustive()
    }
}

// The settings an operator asks to save or test. `None` keeps what is stored
// for the secret; the certificates say so themselves.
#[derive(Debug, Clone)]
pub struct ProviderDraft {
    pub display_name: String,
    pub issuer: String,
    pub client_id: String,
    pub client_secret: Option<Secret>,
    pub extra_scopes: String,
    pub groups_claim: String,
    pub required_group: Option<String>,
    pub allowed_subject: Option<String>,
    pub ca_pem: CaChange,
    pub enabled: bool,
    pub password_login_disabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaChange {
    Keep,
    Clear,
    Set(String),
}

// Why provider settings were not saved.
#[derive(Debug, thiserror::Error)]
pub enum ProviderRefusal {
    #[error("the provider needs a name of at most {MAX_NAME_CHARS} characters")]
    NameInvalid,
    #[error("the {} is too long", .0.label())]
    TooLong(DraftField),
    #[error("an allowed account or a required group must be set to enable the provider")]
    GateRequired,
    #[error("sign in with the provider before turning password sign-in off")]
    ProviderSessionRequired,
    #[error(transparent)]
    Provider(#[from] OidcError),
    #[error("the sign-in provider could not be stored")]
    Storage(#[from] StateError),
    #[error("the storage task stopped")]
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DraftField {
    Issuer,
    ClientSecret,
    ExtraScopes,
    RequiredGroup,
    AllowedSubject,
    CaCertificate,
}

impl DraftField {
    fn label(self) -> &'static str {
        match self {
            Self::Issuer => "issuer",
            Self::ClientSecret => "client secret",
            Self::ExtraScopes => "list of extra scopes",
            Self::RequiredGroup => "required group",
            Self::AllowedSubject => "allowed account",
            Self::CaCertificate => "CA certificate",
        }
    }

    fn max_bytes(self) -> usize {
        match self {
            Self::Issuer => MAX_ISSUER_BYTES,
            Self::ClientSecret => MAX_SECRET_BYTES,
            Self::ExtraScopes => MAX_SCOPES_BYTES,
            Self::RequiredGroup => MAX_GROUP_LEN,
            Self::AllowedSubject => MAX_SUBJECT_BYTES,
            Self::CaCertificate => MAX_CA_PEM_BYTES,
        }
    }
}

// The code refused provider settings answer with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderRefusalCode {
    NameInvalid,
    SettingTooLong,
    GateRequired,
    SessionRequired,
    // The provider's own reason, under its code.
    Provider(Reason),
    Internal,
}

impl ProviderRefusalCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NameInvalid => "OIDC_NAME_INVALID",
            Self::SettingTooLong => "OIDC_SETTING_TOO_LONG",
            Self::GateRequired => "OIDC_GATE_REQUIRED",
            Self::SessionRequired => "OIDC_SESSION_REQUIRED",
            Self::Provider(reason) => reason.code(),
            Self::Internal => "INTERNAL",
        }
    }
}

impl ProviderRefusal {
    pub fn code(&self) -> ProviderRefusalCode {
        match self {
            Self::NameInvalid => ProviderRefusalCode::NameInvalid,
            Self::TooLong(_) => ProviderRefusalCode::SettingTooLong,
            Self::GateRequired => ProviderRefusalCode::GateRequired,
            Self::ProviderSessionRequired => ProviderRefusalCode::SessionRequired,
            Self::Provider(error) => ProviderRefusalCode::Provider(error.reason()),
            Self::Storage(_) | Self::Stopped => ProviderRefusalCode::Internal,
        }
    }
}

// What went wrong first when a provider was checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderStep {
    // A setting is not one a provider can be reached with.
    Settings,
    // The provider's address did not answer.
    Unreachable,
    Timeout,
    // Its certificate was refused.
    Tls,
    // Its address is a private one and those are not allowed.
    AddressRefused,
    // Its discovery document was not usable.
    Discovery,
    // Its discovery document names another issuer.
    IssuerMismatch,
    // Its signing keys were not usable.
    Keys,
}

// The step a failed check stopped at.
pub fn failed_step(error: &OidcError) -> ProviderStep {
    match error.reason() {
        Reason::ProviderUnreachable | Reason::ProviderUnavailable => ProviderStep::Unreachable,
        Reason::ProviderTimeout => ProviderStep::Timeout,
        Reason::ProviderTls => ProviderStep::Tls,
        Reason::ProviderAddressRefused => ProviderStep::AddressRefused,
        Reason::DiscoveryIssuerMismatch => ProviderStep::IssuerMismatch,
        // These are told apart by the address that was being asked.
        Reason::IssuerInvalid
        | Reason::ClientIdInvalid
        | Reason::ClientSecretInvalid
        | Reason::RedirectUriInvalid
        | Reason::ScopeInvalid
        | Reason::GroupsClaimNameInvalid
        | Reason::CaCertificateInvalid
        | Reason::ProviderHttpStatus
        | Reason::ResponseTooLarge
        | Reason::ResponseMalformed
        | Reason::DiscoveryInvalid
        | Reason::DiscoveryUnsupported
        | Reason::JwksInvalid
        | Reason::KeyUnknown
        | Reason::CallbackMalformed
        | Reason::StateMismatch
        | Reason::IssuerParameterMissing
        | Reason::IssuerParameterMismatch
        | Reason::AuthorizationRefused
        | Reason::TokenRequestRefused
        | Reason::TokenResponseInvalid
        | Reason::TokenMalformed
        | Reason::TokenHeaderUnsupported
        | Reason::TokenTypeRejected
        | Reason::TokenAlgorithmRejected
        | Reason::TokenSignatureInvalid
        | Reason::TokenIssuerMismatch
        | Reason::TokenAudienceMismatch
        | Reason::TokenAzpMismatch
        | Reason::TokenExpired
        | Reason::TokenNotYetValid
        | Reason::TokenTooOld
        | Reason::TokenClaimMissing
        | Reason::TokenClaimInvalid
        | Reason::NonceMismatch
        | Reason::AtHashMismatch
        | Reason::UserInfoSubjectMismatch
        | Reason::UserInfoFormatUnsupported
        | Reason::LogoutTokenEventMissing
        | Reason::LogoutTokenNoncePresent
        | Reason::LogoutTokenSubjectMissing
        | Reason::LogoutTokenSessionOnly
        | Reason::LogoutTokenRepeated
        | Reason::RandomUnavailable => match error.endpoint() {
            Some(Endpoint::Discovery | Endpoint::Token | Endpoint::UserInfo) => {
                ProviderStep::Discovery
            }
            Some(Endpoint::Jwks) => ProviderStep::Keys,
            None => ProviderStep::Settings,
        },
    }
}

// Why a logout notice was not acted on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogoutRefusal {
    // No enabled provider.
    NotAvailable,
    // The provider's keys could not be fetched to verify the notice.
    ProviderDown,
    // The notice does not verify, names no account, or was already acted on.
    Invalid(Reason),
    // More notices at once than are remembered.
    Busy,
    // The sessions could not be ended; the same notice may be sent again.
    Failed,
}

impl OidcSignIn {
    // Reaches the provider over the route saved for sign-in.
    pub fn routed(runtime: Arc<ProxyRuntime>) -> Self {
        Self::new(RoutedConnector(runtime), SystemClock, OsRandom)
    }

    pub fn new(
        connector: impl ProviderConnector + 'static,
        clock: impl Clock + 'static,
        random: impl RandomSource + 'static,
    ) -> Self {
        Self(Arc::new(Inner {
            connector: Box::new(connector),
            clock: Box::new(clock),
            random: Box::new(random),
            flows: Mutex::default(),
            link: Mutex::default(),
            logout_ids: Mutex::default(),
            saving: tokio::sync::Mutex::default(),
        }))
    }

    // Now, in Unix seconds, by this service's clock.
    pub fn now(&self) -> i64 {
        unix(self.0.clock.now())
    }

    // Starts a sign-in. Signing in needs the provider enabled; linking an
    // account needs it only saved.
    pub async fn start(
        &self,
        db: &Database,
        mode: FlowMode,
        origin: String,
        redirect_uri: &str,
        return_to: String,
    ) -> Result<Started, SignInReason> {
        let stored = load(db).await?.ok_or(SignInReason::NotAvailable)?;
        if mode == FlowMode::SignIn && !stored.enabled {
            return Err(SignInReason::NotAvailable);
        }
        let link = self.link_for(&stored)?;
        let begun = link
            .provider
            .start_sign_in(
                link.http.as_ref(),
                redirect_uri,
                self.0.random.as_ref(),
                self.0.clock.now(),
            )
            .await
            .map_err(log_refused)?;
        let cookie = Secret::new(random_urlsafe(self.0.random.as_ref(), FLOW_COOKIE_BYTES)?);
        let now = self.now();
        let mut flows = lock(&self.0.flows);
        flows.retain(|flow| flow.waits_at(now));
        while flows.len() >= MAX_FLOWS {
            flows.pop_front();
        }
        flows.push_back(Flow {
            cookie: cookie.clone(),
            started_at: now,
            mode,
            origin,
            return_to,
            pending: begun.pending,
            link,
        });
        Ok(Started {
            url: begun.url.to_string(),
            cookie,
        })
    }

    // Takes out the sign-in a callback belongs to: its cookie and its `state`
    // must both be that sign-in's. A callback with another `state` leaves it
    // waiting.
    pub fn take(
        &self,
        cookie: Option<&str>,
        callback: &[(String, String)],
    ) -> Result<TakenFlow, SignInReason> {
        let cookie = cookie.ok_or(SignInReason::Expired)?;
        let now = self.now();
        let mut flows = lock(&self.0.flows);
        flows.retain(|flow| flow.waits_at(now));
        let index = flows
            .iter()
            .position(|flow| flow.cookie.matches(cookie))
            .ok_or(SignInReason::Expired)?;
        let state = callback.iter().find(|(name, _)| name == "state");
        if !state.is_some_and(|(_, state)| flows[index].pending.state.matches(state)) {
            return Err(SignInReason::Protocol(Reason::StateMismatch));
        }
        let flow = flows.remove(index).ok_or(SignInReason::Expired)?;
        Ok(TakenFlow {
            mode: flow.mode,
            origin: flow.origin,
            return_to: flow.return_to,
            pending: flow.pending,
            link: flow.link,
        })
    }

    // Completes a sign-in: verifies the person with the provider, then lets
    // them in or links their account. The provider must still be the one the
    // sign-in started with.
    pub async fn complete(
        &self,
        db: &Database,
        flow: &TakenFlow,
        callback: &[(String, String)],
    ) -> Result<Completed, SignInReason> {
        let stored = self.unchanged(db, flow).await?;
        let needs_groups = flow.mode == FlowMode::SignIn && stored.required_group.is_some();
        let identity = flow
            .link
            .provider
            .finish_sign_in(
                flow.link.http.as_ref(),
                callback,
                &flow.pending,
                if needs_groups {
                    GroupsUse::Needed
                } else {
                    GroupsUse::NotNeeded
                },
                self.0.clock.now(),
            )
            .await
            .map_err(log_refused)?;
        // The provider was asked meanwhile, so what may sign in is read again.
        let stored = self.unchanged(db, flow).await?;
        match &flow.mode {
            FlowMode::SignIn => {
                check_gate(&stored, &identity.subject, &identity.groups)?;
                Ok(Completed::SignedIn {
                    subject: identity.subject,
                })
            }
            FlowMode::Link { session } => {
                let session = session.clone();
                let now = self.now();
                let kept = blocking(db, move |db| {
                    if db.get_active_browser_session(&session, now)?.is_none() {
                        return Ok(Err(SignInReason::SessionEnded));
                    }
                    Ok(
                        if db.set_oidc_allowed_subject(
                            &stored.issuer,
                            &stored.client_id,
                            &identity.subject,
                        )? {
                            Ok(Completed::Linked)
                        } else {
                            Err(SignInReason::ProviderChanged)
                        },
                    )
                })
                .await?;
                if kept.is_ok() {
                    tracing::info!("sign-in provider account linked");
                }
                kept
            }
        }
    }

    // The stored provider, while it is still the one the sign-in started with.
    async fn unchanged(
        &self,
        db: &Database,
        flow: &TakenFlow,
    ) -> Result<StoredOidcProvider, SignInReason> {
        let stored = load(db).await?.ok_or(SignInReason::NotAvailable)?;
        if flow.mode == FlowMode::SignIn && !stored.enabled {
            return Err(SignInReason::NotAvailable);
        }
        if !flow.link.serves(&stored) {
            return Err(SignInReason::ProviderChanged);
        }
        Ok(stored)
    }

    // Acts on a logout notice the provider sent: every session the provider
    // signed in as the account it names ends. `Ok` does not say whether
    // anything matched.
    pub async fn back_channel_logout(
        &self,
        db: &Database,
        logout_token: &str,
    ) -> Result<(), LogoutRefusal> {
        let stored = load(db)
            .await
            .map_err(|_| LogoutRefusal::Failed)?
            .filter(|stored| stored.enabled)
            .ok_or(LogoutRefusal::NotAvailable)?;
        let link = self
            .link_for(&stored)
            .map_err(|_| LogoutRefusal::NotAvailable)?;
        let notice = link
            .provider
            .verify_logout_token(link.http.as_ref(), logout_token, self.0.clock.now())
            .await
            .map_err(|error| match error.reason() {
                Reason::ProviderUnreachable
                | Reason::ProviderTimeout
                | Reason::ProviderTls
                | Reason::ProviderAddressRefused
                | Reason::ProviderUnavailable
                | Reason::ProviderHttpStatus => LogoutRefusal::ProviderDown,
                reason => LogoutRefusal::Invalid(reason),
            })?;
        let subject = notice
            .require_subject()
            .map_err(|error| LogoutRefusal::Invalid(error.reason()))?
            .to_owned();
        let id = hash_api_key(&notice.token_id);
        let now = self.now();
        {
            let mut seen = lock(&self.0.logout_ids);
            seen.retain(|_, until| *until >= now);
            if seen.contains_key(&id) {
                return Err(LogoutRefusal::Invalid(Reason::LogoutTokenRepeated));
            }
            if seen.len() >= MAX_LOGOUT_IDS {
                return Err(LogoutRefusal::Busy);
            }
            seen.insert(id, notice.remember_until());
        }
        let ended = blocking(db, move |db| db.revoke_oidc_subject_sessions(&subject, now)).await;
        match ended {
            Ok(ended) => {
                tracing::info!(ended, "sign-in provider logout notice accepted");
                Ok(())
            }
            Err(_) => {
                lock(&self.0.logout_ids).remove(&id);
                Err(LogoutRefusal::Failed)
            }
        }
    }

    // Asks the provider a draft describes for its document and keys, and
    // stores nothing.
    pub async fn test(&self, db: &Database, draft: ProviderDraft) -> Result<(), ProviderRefusal> {
        let stored = stored_provider(db).await?;
        let settings = settle(draft, stored.as_ref())?;
        self.check(&settings).await.map(|_| ())
    }

    // Saves the provider. An enabled one, and one whose connection settings
    // changed, must answer first. `by` is how the caller's own browser session
    // was signed in, `None` for a caller without one.
    pub async fn save(
        &self,
        db: &Database,
        draft: ProviderDraft,
        by: Option<SignInMethod>,
    ) -> Result<StoredOidcProvider, ProviderRefusal> {
        let _saving = self.0.saving.lock().await;
        let stored = stored_provider(db).await?;
        let settings = settle(draft, stored.as_ref())?;
        if settings.enabled
            && settings.allowed_subject.is_none()
            && settings.required_group.is_none()
        {
            return Err(ProviderRefusal::GateRequired);
        }
        if settings.password_login_disabled && !matches!(by, Some(SignInMethod::Oidc { .. })) {
            return Err(ProviderRefusal::ProviderSessionRequired);
        }
        let moved = stored.as_ref().is_none_or(|stored| {
            stored.issuer != settings.issuer
                || stored.client_id != settings.client_id
                || stored.ca_pem != settings.ca_pem
        });
        let checked = if settings.enabled || moved {
            Some(self.check(&settings).await?)
        } else {
            self.open(&settings)?;
            None
        };
        let kept = settings.clone();
        let write = db.clone();
        // Another provider's accounts are other people: the sessions the old
        // one signed in end with it.
        let replaced = stored.as_ref().is_some_and(|stored| {
            stored.issuer != settings.issuer || stored.client_id != settings.client_id
        });
        let now = self.now();
        tokio::task::spawn_blocking(move || {
            write.save_oidc_provider(&kept)?;
            if replaced {
                write.revoke_oidc_sessions(now)?;
            }
            Ok::<_, StateError>(())
        })
        .await
        .map_err(|_| ProviderRefusal::Stopped)??;
        if replaced {
            lock(&self.0.flows).clear();
        }
        *lock(&self.0.link) = checked;
        tracing::info!(
            enabled = settings.enabled,
            password_login = !settings.password_login_disabled,
            "sign-in provider saved"
        );
        Ok(settings)
    }

    // Removes the provider and ends every session it signed in.
    pub async fn delete(&self, db: &Database) -> Result<bool, ProviderRefusal> {
        let _saving = self.0.saving.lock().await;
        let now = self.now();
        let write = db.clone();
        let removed = tokio::task::spawn_blocking(move || write.delete_oidc_provider(now))
            .await
            .map_err(|_| ProviderRefusal::Stopped)??;
        *lock(&self.0.link) = None;
        lock(&self.0.flows).clear();
        if removed {
            tracing::info!("sign-in provider removed");
        }
        Ok(removed)
    }

    async fn check(&self, settings: &StoredOidcProvider) -> Result<Arc<Link>, ProviderRefusal> {
        let link = self.open(settings)?;
        link.provider
            .check(link.http.as_ref(), self.0.clock.now())
            .await?;
        Ok(Arc::new(link))
    }

    fn open(&self, settings: &StoredOidcProvider) -> Result<Link, OidcError> {
        let provider = OidcProvider::new(ProviderSettings {
            issuer: settings.issuer.clone(),
            client_id: settings.client_id.clone(),
            client_secret: settings.client_secret.clone(),
            extra_scopes: settings
                .extra_scopes
                .split_whitespace()
                .map(str::to_owned)
                .collect(),
            groups_claim: GroupsClaimName::new(&settings.groups_claim)?,
        })?;
        Ok(Link {
            http: self.0.connector.connect(settings.ca_pem.as_deref())?,
            provider,
            settings: settings.clone(),
        })
    }

    fn link_for(&self, stored: &StoredOidcProvider) -> Result<Arc<Link>, SignInReason> {
        let mut held = lock(&self.0.link);
        if let Some(link) = held.as_ref().filter(|link| link.serves(stored)) {
            return Ok(Arc::clone(link));
        }
        let link = Arc::new(self.open(stored).map_err(log_refused)?);
        *held = Some(Arc::clone(&link));
        Ok(link)
    }
}

impl Flow {
    fn waits_at(&self, now: i64) -> bool {
        now >= self.started_at && now - self.started_at < FLOW_TTL_SECS
    }
}

// Every condition that is set must hold.
fn check_gate(
    stored: &StoredOidcProvider,
    subject: &str,
    groups: &GroupsClaim,
) -> Result<(), SignInReason> {
    if stored.allowed_subject.is_none() && stored.required_group.is_none() {
        return Err(SignInReason::AccountNotAllowed);
    }
    if stored
        .allowed_subject
        .as_deref()
        .is_some_and(|allowed| allowed != subject)
    {
        return Err(SignInReason::AccountNotAllowed);
    }
    let Some(required) = stored.required_group.as_ref() else {
        return Ok(());
    };
    match groups {
        GroupsClaim::Present { groups, .. } if groups.contains(required) => Ok(()),
        GroupsClaim::Present { .. } => Err(SignInReason::GroupRequired),
        GroupsClaim::Absent => Err(SignInReason::GroupsMissing),
        GroupsClaim::Malformed(_) => Err(SignInReason::GroupsMalformed),
        GroupsClaim::TooMany { .. } => Err(SignInReason::GroupsTooMany),
    }
}

// A draft as it would be stored, with what it leaves out taken from what is.
fn settle(
    draft: ProviderDraft,
    stored: Option<&StoredOidcProvider>,
) -> Result<StoredOidcProvider, ProviderRefusal> {
    let display_name = draft.display_name.trim().to_owned();
    if display_name.is_empty()
        || display_name.chars().count() > MAX_NAME_CHARS
        || display_name.chars().any(char::is_control)
    {
        return Err(ProviderRefusal::NameInvalid);
    }
    let set = |value: Option<String>| value.filter(|value| !value.trim().is_empty());
    let settings = StoredOidcProvider {
        display_name,
        issuer: draft.issuer.trim().to_owned(),
        client_id: draft.client_id.trim().to_owned(),
        client_secret: draft
            .client_secret
            .filter(|secret| !secret.is_empty())
            .or_else(|| stored.map(|stored| stored.client_secret.clone()))
            .unwrap_or_else(|| Secret::new("")),
        extra_scopes: draft
            .extra_scopes
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" "),
        groups_claim: GroupsClaimName::new(&draft.groups_claim)?
            .as_str()
            .to_owned(),
        required_group: set(draft.required_group),
        allowed_subject: set(draft.allowed_subject),
        ca_pem: match draft.ca_pem {
            CaChange::Keep => stored.and_then(|stored| stored.ca_pem.clone()),
            CaChange::Clear => None,
            CaChange::Set(pem) => set(Some(pem)),
        },
        enabled: draft.enabled,
        // Without an enabled provider, the password is the way in.
        password_login_disabled: draft.enabled && draft.password_login_disabled,
    };
    for (field, value) in [
        (DraftField::Issuer, Some(settings.issuer.as_str())),
        (
            DraftField::ClientSecret,
            Some(settings.client_secret.expose()),
        ),
        (
            DraftField::ExtraScopes,
            Some(settings.extra_scopes.as_str()),
        ),
        (
            DraftField::RequiredGroup,
            settings.required_group.as_deref(),
        ),
        (
            DraftField::AllowedSubject,
            settings.allowed_subject.as_deref(),
        ),
        (DraftField::CaCertificate, settings.ca_pem.as_deref()),
    ] {
        if value.is_some_and(|value| value.len() > field.max_bytes()) {
            return Err(ProviderRefusal::TooLong(field));
        }
    }
    Ok(settings)
}

async fn stored_provider(db: &Database) -> Result<Option<StoredOidcProvider>, ProviderRefusal> {
    let db = db.clone();
    Ok(tokio::task::spawn_blocking(move || db.oidc_provider())
        .await
        .map_err(|_| ProviderRefusal::Stopped)??)
}

async fn load(db: &Database) -> Result<Option<StoredOidcProvider>, SignInReason> {
    blocking(db, |db| db.oidc_provider()).await
}

async fn blocking<T: Send + 'static>(
    db: &Database,
    work: impl FnOnce(&Database) -> Result<T, StateError> + Send + 'static,
) -> Result<T, SignInReason> {
    let db = db.clone();
    match tokio::task::spawn_blocking(move || work(&db)).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            tracing::error!(%error, "sign-in provider storage failed");
            Err(SignInReason::Failed)
        }
        Err(error) => {
            tracing::error!(%error, "sign-in provider storage task failed");
            Err(SignInReason::Failed)
        }
    }
}

// The error carries no secret, token or code.
fn log_refused(error: OidcError) -> SignInReason {
    tracing::warn!(code = error.reason().code(), %error, "provider sign-in refused");
    error.into()
}

// Nothing panics while holding one of these locks, so a poisoned one still
// holds whole data.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
