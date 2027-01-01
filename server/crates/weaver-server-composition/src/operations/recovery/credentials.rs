// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::JobsArchivePasswordInternalQueries;
use crate::settings::queries::SettingsQueries;
use crate::{Database, StateError};
use weaver_server_db::persistence::store_fault::Source;
use weaver_server_db::persistence::store_fault::{
    ConflictFault, CredentialRow, SealedList, StoredCredential,
};

// The start-up credential reads of the queue. Each predicate is the one a
// partial index of migration 90 is built on, so the reads walk only the jobs
// that hold the credential.
pub(crate) const ACTIVE_JOB_PASSWORDS_SQL: &str =
    "SELECT job_id AS id, password FROM active_jobs WHERE password IS NOT NULL";
pub(crate) const ACTIVE_JOB_PASSWORD_CANDIDATES_SQL: &str = "SELECT job_id AS id, password_candidates AS password FROM active_jobs WHERE password_candidates IS NOT NULL";

// A linked VPN account's session and tunnel settings, both encrypted with
// the instance key. The table is capped at a few accounts.
const VPN_ACCOUNT_SESSIONS_SQL: &str =
    "SELECT id, session AS password FROM vpn_provider_accounts WHERE session IS NOT NULL";
const VPN_ACCOUNT_TUNNELS_SQL: &str = "SELECT id, tunnel AS password FROM vpn_provider_accounts";

// The sign-in provider's client secret: at most one row.
const OIDC_CLIENT_SECRET_SQL: &str = "SELECT id, client_secret AS password FROM oidc_provider";

// The one-time code secret: at most one row.
const ONE_TIME_CODE_SECRET_SQL: &str = "SELECT id, secret AS password FROM one_time_code";

// Each column the sealing pass seals: what it holds, whether its table has
// a row that holds one, and one stored value of it. A seen item does not
// count: its id is a digest no key is needed for, and a link that does not
// decrypt reads as none, so a key lost never refuses a start for one.
const SEALED_COLUMNS: [(SealedList, &str, &str); 3] = [
    (
        SealedList::TorrentMetainfo,
        "SELECT 1 AS held FROM torrent_metainfo LIMIT 1",
        "SELECT metainfo AS sample FROM torrent_metainfo LIMIT 1",
    ),
    (
        SealedList::TorrentTrackerUrl,
        "SELECT 1 AS held FROM torrent_trackers LIMIT 1",
        "SELECT url AS sample FROM torrent_trackers LIMIT 1",
    ),
    (
        SealedList::RssFeedUrl,
        "SELECT 1 AS held FROM rss_feeds WHERE url <> '' LIMIT 1",
        "SELECT url AS sample FROM rss_feeds WHERE url <> '' LIMIT 1",
    ),
];

pub trait StoredCredentialQueries {
    fn has_encrypted_credentials(&self) -> Result<bool, StateError>;
    fn validate_encrypted_credentials(
        &self,
        key: &crate::persistence::encryption::EncryptionKey,
    ) -> Result<(), StateError>;
    fn migrate_plaintext_credentials(&self) -> Result<(), StateError>;
}

impl StoredCredentialQueries for Database {
    // Return whether any persisted credential requires the encryption key.
    // The active-job reads are served by the partial indexes of migration
    // 90, so they walk only the jobs with a password, not the whole queue.
    // This check intentionally reads raw storage before a key is installed so
    // startup can refuse to replace a missing key over encrypted state.
    fn has_encrypted_credentials(&self) -> Result<bool, StateError> {
        use crate::persistence::encryption::is_encrypted;
        use crate::persistence::sql_runtime::SqlRuntime;

        if self.automatic_backup_ciphertext()?.is_some()
            || !self.validated_archive_password_ciphertexts()?.is_empty()
        {
            return Ok(true);
        }
        let datastore = self.datastore();
        let encrypted_credentials_exist = self.run_sql_blocking_read(async move {
            for query in [
                "SELECT password FROM servers WHERE password IS NOT NULL",
                "SELECT password FROM smb_shares WHERE password IS NOT NULL",
                "SELECT password FROM rss_feeds WHERE password IS NOT NULL",
                "SELECT password FROM proxy_profiles WHERE password IS NOT NULL",
                "SELECT secret AS password FROM cross_seed_search_sources WHERE secret IS NOT NULL",
                "SELECT address AS password FROM webhooks",
                "SELECT password FROM webhooks WHERE password IS NOT NULL",
                "SELECT signing_secret AS password FROM webhooks WHERE signing_secret IS NOT NULL",
                "SELECT value AS password FROM webhook_headers",
                VPN_ACCOUNT_SESSIONS_SQL,
                VPN_ACCOUNT_TUNNELS_SQL,
                OIDC_CLIENT_SECRET_SQL,
                ONE_TIME_CODE_SECRET_SQL,
                ACTIVE_JOB_PASSWORDS_SQL,
                ACTIVE_JOB_PASSWORD_CANDIDATES_SQL,
                "SELECT source_password AS password FROM semantic_duplicate_candidates WHERE source_password IS NOT NULL",
                "SELECT value AS password FROM secrets",
                "SELECT value AS password FROM settings WHERE key = 'archive_passwords'",
                "SELECT sealed_value AS password FROM script_instance_inputs WHERE sealed_value IS NOT NULL",
            ] {
                let rows = SqlRuntime::fetch_all(datastore.read_exec(), query, &[]).await?;
                for row in rows {
                    if is_encrypted(&row.text("password")?) {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        })?;
        if encrypted_credentials_exist {
            return Ok(true);
        }
        self.has_sealed_secrets()
    }

    // Prove that every encrypted persisted credential can be authenticated by
    // the selected key before startup exposes any decrypted configuration.
    fn validate_encrypted_credentials(
        &self,
        key: &crate::persistence::encryption::EncryptionKey,
    ) -> Result<(), StateError> {
        use crate::persistence::encryption::{decrypt_value, is_encrypted};
        use crate::persistence::sql_runtime::SqlRuntime;

        for ciphertext in self.validated_archive_password_ciphertexts()? {
            if !is_encrypted(&ciphertext) {
                return Err(StateError::from(ConflictFault::ValidatedPasswordPlain));
            }
            decrypt_value(key, &ciphertext)
                .map_err(|_| StateError::from(ConflictFault::ValidatedPasswordNotOpened))?;
        }
        if let Some(ciphertext) = self.automatic_backup_ciphertext()? {
            if !is_encrypted(&ciphertext) {
                return Err(StateError::from(ConflictFault::BackupKeyPlain));
            }
            decrypt_value(key, &ciphertext).map_err(|error| {
                StateError::from(ConflictFault::CredentialNotOpened {
                    credential: StoredCredential::AutomaticBackupKey,
                    error,
                })
            })?;
        }
        self.validate_sealed_secrets(key)?;
        let datastore = self.datastore();
        let credential_key = key.clone();
        self.run_sql_blocking_read(async move {
            for (kind, query) in [
                (
                    CredentialRow::Server,
                    "SELECT id, password FROM servers WHERE password IS NOT NULL",
                ),
                (
                    CredentialRow::SmbShare,
                    "SELECT id, password FROM smb_shares WHERE password IS NOT NULL",
                ),
                (
                    CredentialRow::RssFeed,
                    "SELECT id, password FROM rss_feeds WHERE password IS NOT NULL",
                ),
                (
                    CredentialRow::Proxy,
                    "SELECT id, password FROM proxy_profiles WHERE password IS NOT NULL",
                ),
                (
                    CredentialRow::CrossSeedSource,
                    "SELECT id, secret AS password FROM cross_seed_search_sources WHERE secret IS NOT NULL",
                ),
                (
                    CredentialRow::WebhookAddress,
                    "SELECT id, address AS password FROM webhooks",
                ),
                (
                    CredentialRow::WebhookPassword,
                    "SELECT id, password FROM webhooks WHERE password IS NOT NULL",
                ),
                (
                    CredentialRow::WebhookSigningSecret,
                    "SELECT id, signing_secret AS password FROM webhooks WHERE signing_secret IS NOT NULL",
                ),
                (
                    CredentialRow::WebhookHeader,
                    "SELECT webhook_id AS id, value AS password FROM webhook_headers",
                ),
                (CredentialRow::VpnSession, VPN_ACCOUNT_SESSIONS_SQL),
                (CredentialRow::VpnTunnel, VPN_ACCOUNT_TUNNELS_SQL),
                (CredentialRow::SignInProvider, OIDC_CLIENT_SECRET_SQL),
                (CredentialRow::OneTimeCode, ONE_TIME_CODE_SECRET_SQL),
                (
                    CredentialRow::ArchiveJob,
                    ACTIVE_JOB_PASSWORDS_SQL,
                ),
                (
                    CredentialRow::ArchiveJobCandidates,
                    ACTIVE_JOB_PASSWORD_CANDIDATES_SQL,
                ),
                (
                    CredentialRow::ArchiveCandidate,
                    "SELECT job_id AS id, source_password AS password FROM semantic_duplicate_candidates WHERE source_password IS NOT NULL",
                ),
            ] {
                let rows = SqlRuntime::fetch_all(datastore.read_exec(), query, &[]).await?;
                for row in rows {
                    let id = row.i64("id")?;
                    let password = row.text("password")?;
                    if !is_encrypted(&password) {
                        continue;
                    }
                    decrypt_value(&credential_key, &password).map_err(|error| {
                        StateError::from(ConflictFault::CredentialNotOpened { credential: StoredCredential::Row { kind, id }, error })
                    })?;
                }
            }
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, name, value FROM secrets UNION ALL SELECT 'archive_passwords' AS id, 'archive passwords' AS name, value FROM settings WHERE key = 'archive_passwords'",
                &[],
            )
            .await?;
            for row in rows {
                let value = row.text("value")?;
                if !is_encrypted(&value) {
                    continue;
                }
                decrypt_value(&credential_key, &value).map_err(|error| {
                    StateError::from(ConflictFault::CredentialNotOpened { credential: StoredCredential::Secret { name: row.text("name").unwrap_or_default(), id: row.text("id").unwrap_or_default() }, error })
                })?;
            }
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT instance_id, name, sealed_value FROM script_instance_inputs
                  WHERE sealed_value IS NOT NULL",
                &[],
            )
            .await?;
            for row in rows {
                let value = row.text("sealed_value")?;
                if !is_encrypted(&value) {
                    continue;
                }
                decrypt_value(&credential_key, &value).map_err(|error| {
                    StateError::from(ConflictFault::CredentialNotOpened { credential: StoredCredential::ScriptInput { name: row.text("name").unwrap_or_default(), instance: row.text("instance_id").unwrap_or_default() }, error })
                })?;
            }
            Ok(())
        })
    }

    // Re-encrypt any plaintext passwords in the database.
    //
    // On upgrade from a version without encryption, passwords are stored as
    // plaintext. This reads each one and re-writes it, which triggers the
    // encrypt-on-write path. Idempotent — already-encrypted values pass through.
    fn migrate_plaintext_credentials(&self) -> Result<(), StateError> {
        use crate::persistence::encryption::{encrypt_secret_for_write, is_encrypted};
        use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};

        let Some(key) = self.encryption_key() else {
            return Ok(()); // no key set, nothing to do
        };
        let key = key.clone();
        let datastore = self.datastore();

        self.run_sql_blocking(async move {
            let server_rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, password FROM servers WHERE password IS NOT NULL",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| Ok((row.i64("id")?, row.text("password")?)))
            .collect::<Result<Vec<_>, StateError>>()?
            .into_iter()
            .filter(|(_, pw)| !pw.is_empty() && !is_encrypted(pw))
            .collect::<Vec<_>>();

            for (id, plaintext) in &server_rows {
                let val = Some(plaintext.clone());
                if let Some(encrypted) =
                    encrypt_secret_for_write(Some(&key), &val).map_err(StateError::from)?
                {
                    SqlRuntime::execute(
                        datastore.write_exec(),
                        "UPDATE servers SET password = {} WHERE id = {}",
                        &[SqlArg::Text(encrypted), SqlArg::I64(*id)],
                    )
                    .await?;
                }
            }
            if !server_rows.is_empty() {
                tracing::info!(
                    count = server_rows.len(),
                    "encrypted plaintext server passwords"
                );
            }

            let share_rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, password FROM smb_shares WHERE password IS NOT NULL",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| Ok((row.i64("id")?, row.text("password")?)))
            .collect::<Result<Vec<_>, StateError>>()?
            .into_iter()
            .filter(|(_, pw)| !pw.is_empty() && !is_encrypted(pw))
            .collect::<Vec<_>>();

            for (id, plaintext) in &share_rows {
                let val = Some(plaintext.clone());
                if let Some(encrypted) =
                    encrypt_secret_for_write(Some(&key), &val).map_err(StateError::from)?
                {
                    SqlRuntime::execute(
                        datastore.write_exec(),
                        "UPDATE smb_shares SET password = {} WHERE id = {}",
                        &[SqlArg::Text(encrypted), SqlArg::I64(*id)],
                    )
                    .await?;
                }
            }
            if !share_rows.is_empty() {
                tracing::info!(
                    count = share_rows.len(),
                    "encrypted plaintext SMB share passwords"
                );
            }

            let feed_rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, password FROM rss_feeds WHERE password IS NOT NULL",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| Ok((row.i64("id")?, row.text("password")?)))
            .collect::<Result<Vec<_>, StateError>>()?
            .into_iter()
            .filter(|(_, pw)| !pw.is_empty() && !is_encrypted(pw))
            .collect::<Vec<_>>();

            for (id, plaintext) in &feed_rows {
                let val = Some(plaintext.clone());
                if let Some(encrypted) =
                    encrypt_secret_for_write(Some(&key), &val).map_err(StateError::from)?
                {
                    SqlRuntime::execute(
                        datastore.write_exec(),
                        "UPDATE rss_feeds SET password = {} WHERE id = {}",
                        &[SqlArg::Text(encrypted), SqlArg::I64(*id)],
                    )
                    .await?;
                }
            }
            if !feed_rows.is_empty() {
                tracing::info!(
                    count = feed_rows.len(),
                    "encrypted plaintext RSS feed passwords"
                );
            }

            for (select, update) in [
                (
                    ACTIVE_JOB_PASSWORDS_SQL,
                    "UPDATE active_jobs SET password = {} WHERE job_id = {} AND password = {}",
                ),
                (
                    "SELECT job_id AS id, source_password AS password FROM semantic_duplicate_candidates WHERE source_password IS NOT NULL",
                    "UPDATE semantic_duplicate_candidates SET source_password = {} WHERE job_id = {} AND source_password = {}",
                ),
            ] {
                let rows = SqlRuntime::fetch_all(datastore.read_exec(), select, &[]).await?;
                for row in rows {
                    let password = row.text("password")?;
                    if password.is_empty() || is_encrypted(&password) {
                        continue;
                    }
                    let encrypted = crate::persistence::encryption::seal_value(&key, &password).map_err(StateError::from)?;
                    SqlRuntime::execute(
                        datastore.write_exec(),
                        update,
                        &[
                            SqlArg::Text(encrypted),
                            SqlArg::I64(row.i64("id")?),
                            SqlArg::Text(password),
                        ],
                    )
                    .await?;
                }
            }

            Ok(())
        })
    }
}

trait SealedCredentialQueries {
    fn has_sealed_secrets(&self) -> Result<bool, StateError>;
    fn validate_sealed_secrets(
        &self,
        key: &crate::persistence::encryption::EncryptionKey,
    ) -> Result<(), StateError>;
}

impl SealedCredentialQueries for Database {
    // Whether any torrent or RSS secret is sealed under the instance key:
    // a torrent's metainfo or tracker URL, or a feed's URL. The sealing pass marks itself before its first write, and
    // with its mark set every such value is sealed or about to be, so each
    // table is asked only whether it holds a row: one existence read a
    // column, none of them reading a payload. Without the mark nothing was sealed,
    // and no table is read.
    fn has_sealed_secrets(&self) -> Result<bool, StateError> {
        use crate::persistence::sql_runtime::SqlRuntime;

        if self
            .get_setting(crate::torrents::sealed::SEALED_MARK)?
            .is_none()
        {
            return Ok(false);
        }
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            for query in SEALED_COLUMNS.map(|(_, exists, _)| exists) {
                if SqlRuntime::fetch_optional(datastore.read_exec(), query, &[])
                    .await?
                    .is_some()
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    // Prove the selected key opens the sealed torrent and RSS secrets: one
    // stored value of each sealed column is decrypted, so a wrong key is
    // refused at start rather than found torrent by torrent. A column whose
    // sample is not sealed yet proves nothing and passes.
    fn validate_sealed_secrets(
        &self,
        key: &crate::persistence::encryption::EncryptionKey,
    ) -> Result<(), StateError> {
        use crate::persistence::encryption::{decrypt_value, is_encrypted};
        use crate::persistence::sql_runtime::SqlRuntime;

        if self
            .get_setting(crate::torrents::sealed::SEALED_MARK)?
            .is_none()
        {
            return Ok(());
        }
        let datastore = self.datastore();
        let key = key.clone();
        self.run_sql_blocking_read(async move {
            for (kind, _, sample) in SEALED_COLUMNS {
                let Some(row) =
                    SqlRuntime::fetch_optional(datastore.read_exec(), sample, &[]).await?
                else {
                    continue;
                };
                let opened = match kind {
                    SealedList::TorrentMetainfo => {
                        let stored = row.bytes("sample")?;
                        crate::torrents::sealed::is_sealed(&stored).then(|| {
                            crate::torrents::sealed::open_metainfo(Some(&key), stored)
                                .map(drop)
                                .map_err(|error| Box::new(error) as Source)
                        })
                    }
                    SealedList::TorrentTrackerUrl | SealedList::RssFeedUrl => {
                        let stored = row.text("sample")?;
                        is_encrypted(&stored).then(|| {
                            decrypt_value(&key, &stored)
                                .map(drop)
                                .map_err(|error| Box::new(error) as Source)
                        })
                    }
                };
                if let Some(Err(error)) = opened {
                    return Err(StateError::from(ConflictFault::ListedNotOpened {
                        kind,
                        error,
                    }));
                }
            }
            Ok(())
        })
    }
}
