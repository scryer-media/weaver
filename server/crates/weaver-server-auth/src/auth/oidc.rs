// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stored OpenID Connect provider: one row of operator settings, its
// client secret sealed with the instance key.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::encryption::{
    decrypt_value, encrypt_secret_for_write, is_encrypted,
};
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx};
use weaver_server_oidc::Secret;

use super::repository::OIDC_SIGN_IN;

// The most PEM text kept for the provider's own authorities.
pub const MAX_CA_PEM_BYTES: usize = 64 * 1024;

// The provider as the operator saved it. `Debug` never shows the secret.
#[derive(Debug, Clone)]
pub struct StoredOidcProvider {
    pub display_name: String,
    pub issuer: String,
    pub client_id: String,
    pub client_secret: Secret,
    // Scopes asked for beyond the standing ones, separated by spaces.
    pub extra_scopes: String,
    pub groups_claim: String,
    pub required_group: Option<String>,
    pub allowed_subject: Option<String>,
    pub ca_pem: Option<String>,
    pub enabled: bool,
    pub password_login_disabled: bool,
}

// What the sign-in page may know before anyone has signed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcSignInPage {
    // The enabled provider's name, `None` without one.
    pub provider: Option<String>,
    pub password_login: bool,
}

// The names the provider row holds, for the diagnostics filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcProviderNames {
    pub display_name: String,
    pub issuer: String,
    pub client_id: String,
    pub required_group: Option<String>,
    pub allowed_subject: Option<String>,
}

pub trait OidcProviderQueries {
    fn oidc_provider(&self) -> Result<Option<StoredOidcProvider>, StateError>;
    fn oidc_sign_in_page(&self) -> Result<OidcSignInPage, StateError>;
    fn oidc_provider_names(&self) -> Result<Option<OidcProviderNames>, StateError>;
    fn save_oidc_provider(&self, provider: &StoredOidcProvider) -> Result<(), StateError>;
    // Stores the subject allowed to sign in, while the provider is still the
    // one `issuer` and `client_id` name. False when it is not.
    fn set_oidc_allowed_subject(
        &self,
        issuer: &str,
        client_id: &str,
        subject: &str,
    ) -> Result<bool, StateError>;
    // Removes the provider and ends every browser session it signed in.
    fn delete_oidc_provider(&self, now: i64) -> Result<bool, StateError>;
    // Ends every live browser session the provider signed in as `subject`, and
    // says how many.
    fn revoke_oidc_subject_sessions(&self, subject: &str, now: i64) -> Result<u64, StateError>;
    // Ends every live browser session a provider signed in, and says how
    // many. A subject means something only at the provider that named it.
    fn revoke_oidc_sessions(&self, now: i64) -> Result<u64, StateError>;
}

// Turns password sign-in back on, as part of a login reset.
pub(super) async fn restore_password_login(tx: &mut SqlTx<'_>) -> Result<(), StateError> {
    tx.execute(
        "UPDATE oidc_provider SET password_login_disabled = {} WHERE id = 1",
        &[SqlArg::Bool(false)],
    )
    .await?;
    Ok(())
}

impl OidcProviderQueries for Database {
    fn oidc_provider(&self) -> Result<Option<StoredOidcProvider>, StateError> {
        let datastore = self.datastore();
        let key = self.encryption_key().cloned();
        self.run_sql_blocking_read(async move {
            let Some(row) = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT display_name, issuer, client_id, client_secret, extra_scopes, groups_claim,
                        required_group, allowed_subject, ca_pem, enabled, password_login_disabled
                 FROM oidc_provider WHERE id = 1",
                &[],
            )
            .await?
            else {
                return Ok(None);
            };
            let stored = row.text("client_secret")?;
            // A value that does not open is refused here, so a sealed text is
            // never sent to the provider as if it were the secret.
            let client_secret = if is_encrypted(&stored) {
                key.as_ref()
                    .and_then(|key| decrypt_value(key, &stored).ok())
                    .ok_or_else(|| {
                        StateError::Conflict(
                            "the sign-in provider's client secret cannot be decrypted".into(),
                        )
                    })?
            } else {
                stored
            };
            Ok(Some(StoredOidcProvider {
                display_name: row.text("display_name")?,
                issuer: row.text("issuer")?,
                client_id: row.text("client_id")?,
                client_secret: Secret::new(client_secret),
                extra_scopes: row.text("extra_scopes")?,
                groups_claim: row.text("groups_claim")?,
                required_group: row.opt_text("required_group")?,
                allowed_subject: row.opt_text("allowed_subject")?,
                ca_pem: row.opt_text("ca_pem")?,
                enabled: row.bool("enabled")?,
                password_login_disabled: row.bool("password_login_disabled")?,
            }))
        })
    }

    fn oidc_sign_in_page(&self) -> Result<OidcSignInPage, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT display_name, password_login_disabled FROM oidc_provider
                 WHERE id = 1 AND enabled = {}",
                &[SqlArg::Bool(true)],
            )
            .await?;
            // Without an enabled provider, the password is the way in.
            let Some(row) = row else {
                return Ok(OidcSignInPage {
                    provider: None,
                    password_login: true,
                });
            };
            Ok(OidcSignInPage {
                provider: Some(row.text("display_name")?),
                password_login: !row.bool("password_login_disabled")?,
            })
        })
    }

    fn oidc_provider_names(&self) -> Result<Option<OidcProviderNames>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT display_name, issuer, client_id, required_group, allowed_subject
                 FROM oidc_provider WHERE id = 1",
                &[],
            )
            .await?
            .map(|row| {
                Ok(OidcProviderNames {
                    display_name: row.text("display_name")?,
                    issuer: row.text("issuer")?,
                    client_id: row.text("client_id")?,
                    required_group: row.opt_text("required_group")?,
                    allowed_subject: row.opt_text("allowed_subject")?,
                })
            })
            .transpose()
        })
    }

    fn save_oidc_provider(&self, provider: &StoredOidcProvider) -> Result<(), StateError> {
        if provider
            .ca_pem
            .as_ref()
            .is_some_and(|pem| pem.len() > MAX_CA_PEM_BYTES)
        {
            return Err(StateError::Conflict(
                "the sign-in provider's certificates are too large".into(),
            ));
        }
        let sealed = encrypt_secret_for_write(
            self.encryption_key(),
            &Some(provider.client_secret.expose().to_string()),
        )?
        .unwrap_or_default();
        let datastore = self.datastore();
        let provider = provider.clone();
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO oidc_provider (id, display_name, issuer, client_id, client_secret,
                     extra_scopes, groups_claim, required_group, allowed_subject, ca_pem, enabled,
                     password_login_disabled)
                 VALUES (1, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})
                 ON CONFLICT(id) DO UPDATE SET display_name = excluded.display_name,
                     issuer = excluded.issuer, client_id = excluded.client_id,
                     client_secret = excluded.client_secret, extra_scopes = excluded.extra_scopes,
                     groups_claim = excluded.groups_claim, required_group = excluded.required_group,
                     allowed_subject = excluded.allowed_subject, ca_pem = excluded.ca_pem,
                     enabled = excluded.enabled,
                     password_login_disabled = excluded.password_login_disabled",
                &[
                    SqlArg::Text(provider.display_name),
                    SqlArg::Text(provider.issuer),
                    SqlArg::Text(provider.client_id),
                    SqlArg::Text(sealed),
                    SqlArg::Text(provider.extra_scopes),
                    SqlArg::Text(provider.groups_claim),
                    SqlArg::OptText(provider.required_group),
                    SqlArg::OptText(provider.allowed_subject),
                    SqlArg::OptText(provider.ca_pem),
                    SqlArg::Bool(provider.enabled),
                    SqlArg::Bool(provider.password_login_disabled),
                ],
            )
            .await
            .map(|_| ())
        })
    }

    fn set_oidc_allowed_subject(
        &self,
        issuer: &str,
        client_id: &str,
        subject: &str,
    ) -> Result<bool, StateError> {
        let datastore = self.datastore();
        let args = [
            SqlArg::Text(subject.to_string()),
            SqlArg::Text(issuer.to_string()),
            SqlArg::Text(client_id.to_string()),
        ];
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE oidc_provider SET allowed_subject = {}
                 WHERE id = 1 AND issuer = {} AND client_id = {}",
                &args,
            )
            .await
            .map(|updated| updated > 0)
        })
    }

    fn delete_oidc_provider(&self, now: i64) -> Result<bool, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DeleteOidcProvider, |tx| {
                Box::pin(async move {
                    let removed = tx
                        .execute("DELETE FROM oidc_provider WHERE id = 1", &[])
                        .await?;
                    tx.execute(
                        "UPDATE browser_sessions SET revoked_at = {}
                         WHERE revoked_at IS NULL AND sign_in = {}",
                        &[SqlArg::I64(now), SqlArg::Text(OIDC_SIGN_IN.to_string())],
                    )
                    .await?;
                    Ok(removed > 0)
                })
            })
            .await
        })
    }

    fn revoke_oidc_sessions(&self, now: i64) -> Result<u64, StateError> {
        let datastore = self.datastore();
        let args = [SqlArg::I64(now), SqlArg::Text(OIDC_SIGN_IN.to_string())];
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE browser_sessions SET revoked_at = {}
                 WHERE revoked_at IS NULL AND sign_in = {}",
                &args,
            )
            .await
        })
    }

    fn revoke_oidc_subject_sessions(&self, subject: &str, now: i64) -> Result<u64, StateError> {
        let datastore = self.datastore();
        let args = [
            SqlArg::I64(now),
            SqlArg::I64(now),
            SqlArg::Text(OIDC_SIGN_IN.to_string()),
            SqlArg::Text(subject.to_string()),
        ];
        self.run_sql_blocking(async move {
            // The expiry index bounds this to sessions that have not expired.
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE browser_sessions SET revoked_at = {}
                 WHERE expires_at > {} AND revoked_at IS NULL
                   AND sign_in = {} AND sign_in_subject = {}",
                &args,
            )
            .await
        })
    }
}
