// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlExec, SqlRuntime, SqlTx};

pub const SETUP_COMPLETED_SETTING_KEY: &str = "auth.setup_completed_v1";
pub const SETUP_PENDING_SETTING_KEY: &str = "auth.setup_pending_v1";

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
}

// Whether the request opening a browser session just checked the Weaver
// password. Only a session opened by a password check starts inside the
// fresh-administrator window; any other must verify the password first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPassword {
    Checked,
    NotChecked,
}

// How many expired browser sessions one prune removes.
pub const BROWSER_SESSION_PRUNE_BATCH: i64 = 500;

pub trait AuthRepositoryQueries {
    fn mark_initial_setup_pending(&self) -> Result<(), StateError>;
    fn complete_initial_authenticated_setup(
        &self,
        setup: &InitialAuthenticatedSetup,
    ) -> Result<InitialSetupOutcome, StateError>;
    fn get_auth_credentials(&self) -> Result<Option<AuthCredentials>, StateError>;
    fn set_auth_credentials(&self, username: &str, password_hash: &str) -> Result<(), StateError>;
    fn change_auth_credentials_and_revoke_sessions(
        &self,
        username: &str,
        password_hash: &str,
        now: i64,
    ) -> Result<(), StateError>;
    fn clear_auth_credentials(&self) -> Result<(), StateError>;
    fn create_browser_session(
        &self,
        session: &BrowserSession,
        password: SessionPassword,
    ) -> Result<(), StateError>;
    fn browser_session_revoked(&self, token_hash: &str, now: i64) -> Result<bool, StateError>;
    fn prune_expired_browser_sessions(&self, now: i64) -> Result<u64, StateError>;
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

impl AuthRepositoryQueries for Database {
    // Persist the explicit pending state before exposing first-run setup.
    // Callers must independently establish a new datastore, an explicitly
    // requested credentialless legacy migration, or operator-authorized recovery.
    fn mark_initial_setup_pending(&self) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "mark_initial_setup_pending", |tx| {
                Box::pin(async move {
                    for (key, value) in [
                        (SETUP_PENDING_SETTING_KEY, "pending"),
                        (weaver_server_base::security::SETTING_SECURITY_POLICY_REVISION, weaver_server_base::security::AUTHENTICATED_POLICY_REVISION),
                    ] {
                        tx.execute(
                            "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            &[SqlArg::Text(key.to_string()), SqlArg::Text(value.to_string())],
                        ).await?;
                    }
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
            SqlRuntime::run_in_transaction(&datastore, "complete_initial_authenticated_setup", |tx| {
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
                    let claimed = tx.execute(
                        "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO NOTHING",
                        &[SqlArg::Text(SETUP_COMPLETED_SETTING_KEY.to_string()), SqlArg::Text(setup.completed_at.to_string())],
                    ).await?;
                    if claimed == 0 {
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
                        &[SqlArg::Text(weaver_server_base::security::SETTING_ACCESS_MODE.to_string()), SqlArg::Text("login_required".to_string())],
                    ).await?;
                    tx.execute(
                        "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        &[SqlArg::Text(weaver_server_base::security::SETTING_SECURITY_POLICY_REVISION.to_string()), SqlArg::Text(weaver_server_base::security::AUTHENTICATED_POLICY_REVISION.to_string())],
                    ).await?;
                    let session = setup.browser_session;
                    tx.execute(
                        "INSERT INTO browser_sessions (token_hash, csrf_verifier, origin, client_ip, remembered, created_at, expires_at, revoked_at) VALUES ({}, {}, {}, {}, {}, {}, {}, {})",
                        &[SqlArg::Text(session.token_hash.clone()), SqlArg::Text(session.csrf_verifier), SqlArg::Text(session.origin), SqlArg::OptText(session.client_ip), SqlArg::Bool(session.remembered), SqlArg::I64(session.created_at), SqlArg::I64(session.expires_at), SqlArg::OptI64(session.revoked_at)],
                    ).await?;
                    tx.execute(
                        "INSERT INTO browser_session_verifications (token_hash, verified_at) VALUES ({}, {})",
                        &[SqlArg::Text(session.token_hash), SqlArg::I64(session.created_at)],
                    ).await?;
                    tx.execute(
                        "DELETE FROM settings WHERE key = {}",
                        &[SqlArg::Text(SETUP_PENDING_SETTING_KEY.to_string())],
                    ).await?;
                    Ok(InitialSetupOutcome::Created)
                })
            }).await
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
            SqlRuntime::run_in_transaction(&datastore, "change_auth_credentials", |tx| {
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

    // Clear login credentials (disable login).
    fn clear_auth_credentials(&self) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            SqlRuntime::run_in_transaction(&datastore, "clear_auth_credentials", |tx| {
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
                    Ok(())
                })
            })
            .await
        })
    }

    // Opening a session also prunes one batch of expired ones, so the table
    // shrinks as fast as sessions are opened and no idle timer is needed.
    fn create_browser_session(
        &self,
        session: &BrowserSession,
        password: SessionPassword,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let session = session.clone();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "create_browser_session", |tx| {
                let session = session.clone();
                Box::pin(async move {
                    prune_expired_browser_sessions_in(tx, session.created_at).await?;
                    let token_hash = session.token_hash.clone();
                    let verified_at = session.created_at;
                    tx.execute(
                        "INSERT INTO browser_sessions (token_hash, csrf_verifier, origin, client_ip, remembered, created_at, expires_at, revoked_at)
                         VALUES ({}, {}, {}, {}, {}, {}, {}, {})",
                        &[
                            SqlArg::Text(session.token_hash),
                            SqlArg::Text(session.csrf_verifier),
                            SqlArg::Text(session.origin),
                            SqlArg::OptText(session.client_ip),
                            SqlArg::Bool(session.remembered),
                            SqlArg::I64(session.created_at),
                            SqlArg::I64(session.expires_at),
                            SqlArg::OptI64(session.revoked_at),
                        ],
                    )
                    .await?;
                    if password == SessionPassword::Checked {
                        tx.execute(
                            "INSERT INTO browser_session_verifications (token_hash, verified_at) VALUES ({}, {})",
                            &[SqlArg::Text(token_hash), SqlArg::I64(verified_at)],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    // Whether this token names a session that was signed out and has not yet
    // expired. A revoked row is kept until its expiry for this question.
    fn browser_session_revoked(&self, token_hash: &str, now: i64) -> Result<bool, StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_string();
        self.run_sql_blocking_read(async move {
            Ok(SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT token_hash FROM browser_sessions
                 WHERE token_hash = {} AND revoked_at IS NOT NULL AND expires_at > {}",
                &[SqlArg::Text(token_hash), SqlArg::I64(now)],
            )
            .await?
            .is_some())
        })
    }

    // Remove expired browser sessions and their verifications, one batch per
    // transaction, until none is left. Returns how many sessions went.
    fn prune_expired_browser_sessions(&self, now: i64) -> Result<u64, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let mut pruned = 0;
            loop {
                let batch = SqlRuntime::run_in_transaction(
                    &datastore,
                    "prune_expired_browser_sessions",
                    |tx| Box::pin(async move { prune_expired_browser_sessions_in(tx, now).await }),
                )
                .await?;
                pruned += batch;
                if batch < BROWSER_SESSION_PRUNE_BATCH as u64 {
                    return Ok(pruned);
                }
            }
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
                "SELECT token_hash, csrf_verifier, origin, client_ip, remembered, created_at, expires_at, revoked_at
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
                return Err(StateError::Database(
                    "browser session is no longer active".to_string(),
                ));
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

// Remove one batch of expired browser sessions and their verifications
// inside `tx`, oldest expiry first through `idx_browser_sessions_expiry`.
// Returns how many sessions went.
async fn prune_expired_browser_sessions_in(
    tx: &mut SqlTx<'_>,
    now: i64,
) -> Result<u64, StateError> {
    let expired = tx
        .fetch_all(
            "SELECT token_hash FROM browser_sessions WHERE expires_at <= {} ORDER BY expires_at LIMIT {}",
            &[SqlArg::I64(now), SqlArg::I64(BROWSER_SESSION_PRUNE_BATCH)],
        )
        .await?
        .iter()
        .map(|row| row.text("token_hash").map(SqlArg::Text))
        .collect::<Result<Vec<_>, _>>()?;
    if expired.is_empty() {
        return Ok(0);
    }
    let placeholders = vec!["{}"; expired.len()].join(", ");
    tx.execute(
        &format!("DELETE FROM browser_session_verifications WHERE token_hash IN ({placeholders})"),
        &expired,
    )
    .await?;
    tx.execute(
        &format!("DELETE FROM browser_sessions WHERE token_hash IN ({placeholders})"),
        &expired,
    )
    .await
}
