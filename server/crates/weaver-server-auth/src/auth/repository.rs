// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlExec, SqlRuntime, SqlTx};
use weaver_server_db::persistence::store_fault::AccessStoreFault;

pub const SETUP_COMPLETED_SETTING_KEY: &str = "auth.setup_completed_v1";
pub const SETUP_PENDING_SETTING_KEY: &str = "auth.setup_pending_v1";

// What `SETUP_PENDING_SETTING_KEY` holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupPending {
    // First-time setup waits for its administrator.
    Pending,
}

impl SetupPending {
    // `None` for a value that says no setup is pending, as an absent one does.
    pub fn parse(stored: &str) -> Option<Self> {
        match stored {
            "pending" => Some(Self::Pending),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
        }
    }
}

// What `SETUP_COMPLETED_SETTING_KEY` says of first-run setup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupCompletion {
    // No row: setup is not over.
    NotCompleted,
    // Completed at this time, in epoch seconds.
    Completed { at: i64 },
    // A value no writer stores. Not a finished setup's time, and it never
    // reopens first-run setup.
    Damaged,
}

impl SetupCompletion {
    pub fn from_stored(stored: Option<&str>) -> Self {
        let Some(stored) = stored else {
            return Self::NotCompleted;
        };
        stored
            .parse()
            .map_or(Self::Damaged, |at| Self::Completed { at })
    }
}

#[derive(Debug, Clone)]
pub struct InitialAuthenticatedSetup {
    pub username: String,
    pub password_hash: String,
    pub browser_session: BrowserSession,
    pub completed_at: i64,
    pub bind_address: Option<String>,
    pub trusted_networks: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialSetupOutcome {
    Created,
    AlreadyCompleted,
}

// Stored login credentials (single user).
#[derive(Debug, Clone)]
pub struct AuthCredentials {
    pub username: String,
    pub password_hash: String,
    pub created_at: i64,
    pub updated_at: i64,
}

// How a browser session was signed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInMethod {
    Password,
    // By the provider, as the account its `sub` names.
    Oidc { subject: String },
    // The Android app that runs this server, by the token drawn at this start.
    // It lives in memory: no stored session is ever one.
    Device,
    // A device paired with that app, by the token it was handed then. Its row
    // is a paired device's, never a stored session's.
    Paired,
    Passkey,
}

impl SignInMethod {
    // What `browser_sessions.sign_in` holds.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Password => PASSWORD_SIGN_IN,
            Self::Oidc { .. } => OIDC_SIGN_IN,
            Self::Device => DEVICE_SIGN_IN,
            Self::Paired => PAIRED_SIGN_IN,
            Self::Passkey => PASSKEY_SIGN_IN,
        }
    }

    // What `browser_sessions.sign_in_subject` holds.
    pub fn subject(&self) -> Option<&str> {
        match self {
            Self::Password | Self::Passkey | Self::Device | Self::Paired => None,
            Self::Oidc { subject } => Some(subject),
        }
    }

    // Whether a session signed in so begins as one whose password was just
    // checked. The provider's word is not the operator's password. The app's
    // own session and a paired device's are never stored, and have no password
    // to have typed.
    const fn starts_verified(&self) -> bool {
        match self {
            Self::Password | Self::Passkey => true,
            Self::Oidc { .. } | Self::Device | Self::Paired => false,
        }
    }

    // The method a stored row names. `None` for a value this version does not
    // know, for a provider session that names no account, and for the app's own
    // and a paired device's, which are never stored as sessions.
    pub fn from_stored(sign_in: &str, subject: Option<String>) -> Option<Self> {
        match sign_in {
            PASSWORD_SIGN_IN => Some(Self::Password),
            OIDC_SIGN_IN => subject.map(|subject| Self::Oidc { subject }),
            PASSKEY_SIGN_IN => Some(Self::Passkey),
            _ => None,
        }
    }
}

// What a person was signed in against. A session opens only while it stands:
// the check itself takes time, and what it was made against may change in it.
#[derive(Clone, PartialEq, Eq)]
pub enum SignInProof {
    // The password that `password_hash` was made of.
    Password {
        password_hash: String,
    },
    Passkey,
    // The word of the provider at `issuer`, for the client `client_id`, and
    // who it was asked to let in: the account, the group, or both, and the
    // claim the group was read from.
    Oidc {
        issuer: String,
        client_id: String,
        subject: String,
        allowed_subject: Option<String>,
        required_group: Option<String>,
        groups_claim: String,
    },
}

// Never the hash.
impl std::fmt::Debug for SignInProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SignInProof").field(&self.method()).finish()
    }
}

impl SignInProof {
    pub fn method(&self) -> SignInMethod {
        match self {
            Self::Password { .. } => SignInMethod::Password,
            Self::Passkey => SignInMethod::Passkey,
            Self::Oidc { subject, .. } => SignInMethod::Oidc {
                subject: subject.clone(),
            },
        }
    }

    // Whether what was checked is what is stored now. The row is written as it
    // stands, so a change of it waits for the session this transaction opens,
    // and then ends it.
    async fn stands(&self, tx: &mut SqlTx<'_>) -> Result<bool, StateError> {
        let held = match self {
            Self::Password { password_hash } => {
                tx.execute(
                    "UPDATE auth_credentials SET password_hash = password_hash
                     WHERE id = 1 AND password_hash = {}",
                    &[SqlArg::Text(password_hash.clone())],
                )
                .await?
            }
            Self::Passkey => return Ok(true),
            Self::Oidc {
                issuer,
                client_id,
                subject: _,
                allowed_subject,
                required_group,
                groups_claim,
            } => {
                tx.execute(
                    "UPDATE oidc_provider SET enabled = enabled
                     WHERE id = 1 AND enabled = {} AND issuer = {} AND client_id = {}
                       AND allowed_subject IS NOT DISTINCT FROM {}
                       AND required_group IS NOT DISTINCT FROM {} AND groups_claim = {}",
                    &[
                        SqlArg::Bool(true),
                        SqlArg::Text(issuer.clone()),
                        SqlArg::Text(client_id.clone()),
                        SqlArg::OptText(allowed_subject.clone()),
                        SqlArg::OptText(required_group.clone()),
                        SqlArg::Text(groups_claim.clone()),
                    ],
                )
                .await?
            }
        };
        Ok(held > 0)
    }
}

const PASSWORD_SIGN_IN: &str = "password";
pub(super) const OIDC_SIGN_IN: &str = "oidc";
const DEVICE_SIGN_IN: &str = "device";
const PAIRED_SIGN_IN: &str = "paired";
const PASSKEY_SIGN_IN: &str = "passkey";

// Server-side record for one browser credential. Raw credentials and CSRF
// values never enter this type: callers pass their one-way verifiers only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserSession {
    pub token_hash: String,
    pub csrf_verifier: String,
    pub origin: String,
    pub client_ip: Option<String>,
    pub remembered: bool,
    pub created_at: i64,
    pub expires_at: i64,
    pub revoked_at: Option<i64>,
    pub sign_in: SignInMethod,
}

pub trait AuthRepositoryQueries {
    fn mark_initial_setup_pending(&self) -> Result<(), StateError>;
    fn complete_initial_authenticated_setup(
        &self,
        setup: &InitialAuthenticatedSetup,
    ) -> Result<InitialSetupOutcome, StateError>;
    fn mark_initial_setup_completed(&self, completed_at: i64) -> Result<(), StateError>;
    fn initial_setup_completion(&self) -> Result<SetupCompletion, StateError>;
    fn get_auth_credentials(&self) -> Result<Option<AuthCredentials>, StateError>;
    fn set_auth_credentials(&self, username: &str, password_hash: &str) -> Result<(), StateError>;
    fn change_auth_credentials_and_revoke_sessions(
        &self,
        username: &str,
        password_hash: &str,
        now: i64,
    ) -> Result<(), StateError>;
    fn clear_auth_credentials(&self) -> Result<(), StateError>;
    fn create_browser_session(&self, session: &BrowserSession) -> Result<(), StateError>;
    // Stores `session` if what its sign-in was checked against still stands.
    // False when it does not, with nothing stored.
    fn create_proven_browser_session(
        &self,
        session: &BrowserSession,
        proof: &SignInProof,
    ) -> Result<bool, StateError>;
    fn get_active_browser_session(
        &self,
        token_hash: &str,
        now: i64,
    ) -> Result<Option<BrowserSession>, StateError>;
    fn revoke_browser_session(&self, token_hash: &str, now: i64) -> Result<(), StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn set_browser_session_expiry(
        &self,
        token_hash: &str,
        expires_at: i64,
    ) -> Result<(), StateError>;
    fn revoke_all_browser_sessions(&self, now: i64) -> Result<(), StateError>;
    fn verify_browser_session_password(
        &self,
        token_hash: &str,
        verified_at: i64,
    ) -> Result<(), StateError>;
    fn browser_session_password_verified_at(
        &self,
        token_hash: &str,
        now: i64,
    ) -> Result<Option<i64>, StateError>;
}

// Stores a new session, with its password check when signing in was one.
async fn insert_browser_session(
    tx: &mut SqlTx<'_>,
    session: BrowserSession,
) -> Result<(), StateError> {
    let verified = session.sign_in.starts_verified();
    tx.execute(
        "INSERT INTO browser_sessions (token_hash, csrf_verifier, origin, client_ip, remembered, created_at, expires_at, revoked_at, sign_in, sign_in_subject)
         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
        &[
            SqlArg::Text(session.token_hash.clone()),
            SqlArg::Text(session.csrf_verifier),
            SqlArg::Text(session.origin),
            SqlArg::OptText(session.client_ip),
            SqlArg::Bool(session.remembered),
            SqlArg::I64(session.created_at),
            SqlArg::I64(session.expires_at),
            SqlArg::OptI64(session.revoked_at),
            SqlArg::Text(session.sign_in.as_str().to_string()),
            SqlArg::OptText(session.sign_in.subject().map(str::to_owned)),
        ],
    )
    .await?;
    if verified {
        tx.execute(
            "INSERT INTO browser_session_verifications (token_hash, verified_at) VALUES ({}, {})",
            &[
                SqlArg::Text(session.token_hash),
                SqlArg::I64(session.created_at),
            ],
        )
        .await?;
    }
    Ok(())
}

// The one writer of the completion mark, in epoch seconds. False when the
// install is marked already.
async fn claim_setup_completed(tx: &mut SqlTx<'_>, completed_at: i64) -> Result<bool, StateError> {
    let claimed = tx
        .execute(
            "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO NOTHING",
            &[
                SqlArg::Text(SETUP_COMPLETED_SETTING_KEY.to_string()),
                SqlArg::Text(completed_at.to_string()),
            ],
        )
        .await?;
    Ok(claimed != 0)
}

impl AuthRepositoryQueries for Database {
    // Persist the explicit pending state before exposing first-run setup.
    // Callers must independently establish a new datastore, an explicitly
    // requested credentialless legacy migration, or operator-authorized recovery.
    fn mark_initial_setup_pending(&self) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::MarkInitialSetupPending, |tx| {
                Box::pin(async move {
                    for (key, value) in [
                        (SETUP_PENDING_SETTING_KEY, SetupPending::Pending.as_str()),
                        (weaver_server_base::security::SETTING_SECURITY_POLICY_REVISION, weaver_server_base::security::PolicyRevision::Authenticated.as_str()),
                    ] {
                        tx.execute(
                            "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            &[SqlArg::Text(key.to_string()), SqlArg::Text(value.to_string())],
                        ).await?;
                    }
                    super::oidc::restore_password_login(tx).await?;
                    super::one_time_codes::delete_all(tx).await?;
                    Ok(())
                })
            }).await
        })
    }

    // Atomically establishes a first-run authenticated installation. The
    // completion marker is the transaction claim: a concurrent setup loses
    // without changing credentials or browser sessions, and any later error
    // rolls that claim back with the rest of the transaction.
    fn complete_initial_authenticated_setup(
        &self,
        setup: &InitialAuthenticatedSetup,
    ) -> Result<InitialSetupOutcome, StateError> {
        let datastore = self.datastore();
        let setup = setup.clone();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::CompleteInitialAuthenticatedSetup, |tx| {
                let setup = setup.clone();
                Box::pin(async move {
                    if SqlRuntime::fetch_optional(
                        SqlExec::Tx(tx),
                        "SELECT key FROM settings WHERE key = {}",
                        &[SqlArg::Text(SETUP_PENDING_SETTING_KEY.to_string())],
                    )
                    .await?
                    .is_none()
                    {
                        return Ok(InitialSetupOutcome::AlreadyCompleted);
                    }
                    if SqlRuntime::fetch_optional(SqlExec::Tx(tx), "SELECT id FROM auth_credentials WHERE id = 1", &[]).await?.is_some() {
                        return Ok(InitialSetupOutcome::AlreadyCompleted);
                    }
                    if !claim_setup_completed(tx, setup.completed_at).await? {
                        return Ok(InitialSetupOutcome::AlreadyCompleted);
                    }
                    tx.execute(
                        "INSERT INTO auth_credentials (id, username, password_hash, created_at, updated_at) VALUES (1, {}, {}, {}, {})",
                        &[SqlArg::Text(setup.username), SqlArg::Text(setup.password_hash), SqlArg::I64(setup.completed_at), SqlArg::I64(setup.completed_at)],
                    ).await?;
                    if let Some(bind_address) = setup.bind_address {
                        tx.execute(
                            "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            &[SqlArg::Text(weaver_server_base::security::SETTING_HTTP_BIND_ADDRESS.to_string()), SqlArg::Text(bind_address)],
                        ).await?;
                    }
                    if let Some(trusted_networks) = setup.trusted_networks {
                        tx.execute(
                            "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            &[SqlArg::Text(weaver_server_base::security::SETTING_TRUSTED_NETWORKS.to_string()), SqlArg::Text(trusted_networks)],
                        ).await?;
                    }
                    tx.execute(
                        "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        &[SqlArg::Text(weaver_server_base::security::SETTING_ACCESS_MODE.to_string()), SqlArg::Text(weaver_server_base::security::AccessMode::LoginRequired.as_setting_value().to_string())],
                    ).await?;
                    tx.execute(
                        "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        &[SqlArg::Text(weaver_server_base::security::SETTING_SECURITY_POLICY_REVISION.to_string()), SqlArg::Text(weaver_server_base::security::PolicyRevision::Authenticated.as_str().to_string())],
                    ).await?;
                    insert_browser_session(tx, setup.browser_session).await?;
                    tx.execute(
                        "DELETE FROM settings WHERE key = {}",
                        &[SqlArg::Text(SETUP_PENDING_SETTING_KEY.to_string())],
                    ).await?;
                    Ok(InitialSetupOutcome::Created)
                })
            }).await
        })
    }

    // Marks an install that already has credentials as set up. An install
    // marked before keeps the mark it has.
    fn mark_initial_setup_completed(&self, completed_at: i64) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(
                &datastore,
                WriteLabel::MarkInitialSetupCompleted,
                |tx| {
                    Box::pin(async move {
                        claim_setup_completed(tx, completed_at).await?;
                        Ok(())
                    })
                },
            )
            .await
        })
    }

    // Whether first-run setup is over, and since when.
    fn initial_setup_completion(&self) -> Result<SetupCompletion, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let stored = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT value FROM settings WHERE key = {}",
                &[SqlArg::Text(SETUP_COMPLETED_SETTING_KEY.to_string())],
            )
            .await?
            .map(|row| row.text("value"))
            .transpose()?;
            Ok(SetupCompletion::from_stored(stored.as_deref()))
        })
    }

    // Get the stored login credentials, if any.
    fn get_auth_credentials(&self) -> Result<Option<AuthCredentials>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT username, password_hash, created_at, updated_at FROM auth_credentials WHERE id = 1",
                &[],
            )
            .await?
            .map(|row| {
                Ok(AuthCredentials {
                    username: row.text("username")?,
                    password_hash: row.text("password_hash")?,
                    created_at: row.i64("created_at")?,
                    updated_at: row.i64("updated_at")?,
                })
            })
            .transpose()
        })
    }

    // Set (insert or replace) login credentials.
    fn set_auth_credentials(&self, username: &str, password_hash: &str) -> Result<(), StateError> {
        let datastore = self.datastore();
        let username = username.to_string();
        let password_hash = password_hash.to_string();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO auth_credentials (id, username, password_hash, created_at, updated_at)
                 VALUES (1, {}, {}, {}, {})
                 ON CONFLICT(id) DO UPDATE SET username = excluded.username, password_hash = excluded.password_hash, updated_at = excluded.updated_at",
                &[
                    SqlArg::Text(username),
                    SqlArg::Text(password_hash),
                    SqlArg::I64(now),
                    SqlArg::I64(now),
                ],
            )
            .await?;
            Ok(())
        })
    }

    // Atomically changes the only administrator password and invalidates all
    // durable browser sessions that could have been established with it.
    fn change_auth_credentials_and_revoke_sessions(
        &self,
        username: &str,
        password_hash: &str,
        now: i64,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let username = username.to_string();
        let password_hash = password_hash.to_string();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ChangeAuthCredentials, |tx| {
                let username = username.clone();
                let password_hash = password_hash.clone();
                Box::pin(async move {
                    tx.execute(
                        "UPDATE auth_credentials SET username = {}, password_hash = {}, updated_at = {} WHERE id = 1",
                        &[SqlArg::Text(username), SqlArg::Text(password_hash), SqlArg::I64(now)],
                    ).await?;
                    tx.execute(
                        "UPDATE browser_sessions SET revoked_at = {} WHERE revoked_at IS NULL",
                        &[SqlArg::I64(now)],
                    ).await?;
                    Ok(())
                })
            }).await
        })
    }

    // Clear login credentials (disable login). Password sign-in is on again
    // with it, so a login reset is never met by a provider that is gone.
    fn clear_auth_credentials(&self) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ClearAuthCredentials, |tx| {
                Box::pin(async move {
                    tx.execute("DELETE FROM auth_credentials WHERE id = 1", &[])
                        .await?;
                    tx.execute(
                        "UPDATE browser_sessions SET revoked_at = {} WHERE revoked_at IS NULL",
                        &[SqlArg::I64(now)],
                    )
                    .await?;
                    tx.execute(
                        "DELETE FROM settings WHERE key = {}",
                        &[SqlArg::Text(SETUP_COMPLETED_SETTING_KEY.to_string())],
                    )
                    .await?;
                    super::oidc::restore_password_login(tx).await?;
                    super::one_time_codes::delete_all(tx).await?;
                    Ok(())
                })
            })
            .await
        })
    }

    fn create_browser_session(&self, session: &BrowserSession) -> Result<(), StateError> {
        let datastore = self.datastore();
        let session = session.clone();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::CreateBrowserSession, |tx| {
                let session = session.clone();
                Box::pin(insert_browser_session(tx, session))
            })
            .await
        })
    }

    fn create_proven_browser_session(
        &self,
        session: &BrowserSession,
        proof: &SignInProof,
    ) -> Result<bool, StateError> {
        let datastore = self.datastore();
        let session = session.clone();
        let proof = proof.clone();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::CreateBrowserSession, |tx| {
                let (session, proof) = (session.clone(), proof.clone());
                Box::pin(async move {
                    if !proof.stands(tx).await? {
                        return Ok(false);
                    }
                    insert_browser_session(tx, session).await?;
                    Ok(true)
                })
            })
            .await
        })
    }

    fn get_active_browser_session(
        &self,
        token_hash: &str,
        now: i64,
    ) -> Result<Option<BrowserSession>, StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_string();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT token_hash, csrf_verifier, origin, client_ip, remembered, created_at, expires_at, revoked_at, sign_in, sign_in_subject
                 FROM browser_sessions WHERE token_hash = {} AND revoked_at IS NULL AND expires_at > {}",
                &[SqlArg::Text(token_hash), SqlArg::I64(now)],
            )
            .await?
            .map(|row| {
                Ok(BrowserSession {
                    token_hash: row.text("token_hash")?,
                    csrf_verifier: row.text("csrf_verifier")?,
                    origin: row.text("origin")?,
                    client_ip: row.opt_text("client_ip")?,
                    remembered: row.bool("remembered")?,
                    created_at: row.i64("created_at")?,
                    expires_at: row.i64("expires_at")?,
                    revoked_at: row.opt_i64("revoked_at")?,
                    sign_in: SignInMethod::from_stored(&row.text("sign_in")?, row.opt_text("sign_in_subject")?).ok_or_else(|| {
                        StateError::from(AccessStoreFault::SessionSignIn)
                    })?,
                })
            })
            .transpose()
        })
    }

    fn revoke_browser_session(&self, token_hash: &str, now: i64) -> Result<(), StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_string();
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE browser_sessions SET revoked_at = {} WHERE token_hash = {} AND revoked_at IS NULL",
                &[SqlArg::I64(now), SqlArg::Text(token_hash)],
            )
            .await
            .map(|_| ())
        })
    }

    // Moves a session's expiry, so a test can expire a live session outright
    // instead of waiting for the wall clock to pass it.
    #[cfg(any(test, feature = "test-support"))]
    fn set_browser_session_expiry(
        &self,
        token_hash: &str,
        expires_at: i64,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_string();
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE browser_sessions SET expires_at = {} WHERE token_hash = {}",
                &[SqlArg::I64(expires_at), SqlArg::Text(token_hash)],
            )
            .await
            .map(|_| ())
        })
    }

    fn revoke_all_browser_sessions(&self, now: i64) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE browser_sessions SET revoked_at = {} WHERE revoked_at IS NULL",
                &[SqlArg::I64(now)],
            )
            .await
            .map(|_| ())
        })
    }

    // Record a successful password check for one active browser session.
    // The session token hash is already a durable verifier, so this table
    // stores no additional credential material.
    fn verify_browser_session_password(
        &self,
        token_hash: &str,
        verified_at: i64,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_string();
        self.run_sql_blocking(async move {
            let updated = SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO browser_session_verifications (token_hash, verified_at)
                 SELECT token_hash, {} FROM browser_sessions
                 WHERE token_hash = {} AND revoked_at IS NULL AND expires_at > {}
                 ON CONFLICT(token_hash) DO UPDATE SET verified_at = excluded.verified_at",
                &[
                    SqlArg::I64(verified_at),
                    SqlArg::Text(token_hash),
                    SqlArg::I64(verified_at),
                ],
            )
            .await?;
            if updated == 0 {
                return Err(StateError::from(AccessStoreFault::SessionEnded));
            }
            Ok(())
        })
    }

    fn browser_session_password_verified_at(
        &self,
        token_hash: &str,
        now: i64,
    ) -> Result<Option<i64>, StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_string();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT verification.verified_at
                 FROM browser_session_verifications verification
                 JOIN browser_sessions session ON session.token_hash = verification.token_hash
                 WHERE verification.token_hash = {} AND session.revoked_at IS NULL AND session.expires_at > {}",
                &[SqlArg::Text(token_hash), SqlArg::I64(now)],
            )
            .await?
            .map(|row| row.i64("verified_at"))
            .transpose()
        })
    }
}
