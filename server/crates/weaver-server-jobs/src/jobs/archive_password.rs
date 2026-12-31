// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#[cfg(any(test, feature = "test-support"))]
use super::attributes::VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::encryption::seal_value;
use weaver_server_db::persistence::sql_runtime::SqlRuntime;
use weaver_server_db::persistence::store_fault::{ConflictFault, SealedSecret};

// The sealed password an archive opened with, of every queued job that
// holds one: the key's index on the attribute rows walks only those rows.
pub const VALIDATED_ARCHIVE_PASSWORD_ACTIVE_SQL: &str =
    "SELECT value FROM job_attributes WHERE key = '__weaver_validated_archive_password'";

// The same of every job in history. The predicate is the one a partial
// index on the history attribute rows is built on, so the read walks only
// those rows, not the whole of history.
pub const VALIDATED_ARCHIVE_PASSWORD_HISTORY_SQL: &str =
    "SELECT value FROM job_history_attributes WHERE key = '__weaver_validated_archive_password'";

pub trait JobsArchivePasswordInternalQueries {
    fn validated_archive_password_ciphertexts(&self) -> Result<Vec<String>, StateError>;
    fn seal_validated_archive_password(&self, password: &str) -> Result<String, StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn validated_archive_password(&self, job_id: u64) -> Result<Option<String>, StateError>;
}

impl JobsArchivePasswordInternalQueries for SqlDatabase {
    fn validated_archive_password_ciphertexts(&self) -> Result<Vec<String>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let mut values = Vec::new();
            for sql in [
                VALIDATED_ARCHIVE_PASSWORD_ACTIVE_SQL,
                VALIDATED_ARCHIVE_PASSWORD_HISTORY_SQL,
            ] {
                for row in SqlRuntime::fetch_all(datastore.read_exec(), sql, &[]).await? {
                    values.push(row.text("value")?);
                }
            }
            Ok(values)
        })
    }

    // The password an archive opened with, sealed under the database key
    // for the job's metadata.
    fn seal_validated_archive_password(&self, password: &str) -> Result<String, StateError> {
        let key = self
            .encryption_key()
            .ok_or_else(|| StateError::from(ConflictFault::NoKey))?;
        seal_value(key, password)
            .map_err(|_| StateError::from(ConflictFault::NotSealed(SealedSecret::ArchivePassword)))
    }

    // The opened password, unsealed. Only tests read it back, to prove it
    // was sealed; no API serves a job's password.
    #[cfg(any(test, feature = "test-support"))]
    fn validated_archive_password(&self, job_id: u64) -> Result<Option<String>, StateError> {
        use weaver_server_db::persistence::encryption::decrypt_value;
        use weaver_server_db::persistence::sql_runtime::SqlArg;
        let datastore = self.datastore();
        let job_id = i64::try_from(job_id).map_err(|_| StateError::from(ConflictFault::JobId))?;
        let sealed = self.run_sql_blocking_read(async move {
            if SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT 1 AS found FROM active_jobs WHERE job_id = {}",
                &[SqlArg::I64(job_id)],
            )
            .await?
            .is_some()
            {
                let stored = super::attribute_store::load_one(
                    weaver_server_db::persistence::attribute_rows::AttributeReader::Store(
                        &datastore,
                    ),
                    job_id,
                )
                .await?;
                return Ok(stored
                    .rows
                    .into_iter()
                    .find(|(_, key, _)| key == VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY)
                    .map(|(_, _, value)| value));
            }
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT value FROM job_history_attributes
                  WHERE job_id = {} AND key = {} ORDER BY position LIMIT 1",
                &[
                    SqlArg::I64(job_id),
                    SqlArg::Text(VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY.to_string()),
                ],
            )
            .await?
            .map(|row| row.text("value"))
            .transpose()
        })?;
        sealed
            .map(|sealed| {
                let key = self
                    .encryption_key()
                    .ok_or_else(|| StateError::from(ConflictFault::NoKey))?;
                decrypt_value(key, &sealed).map_err(|_| {
                    StateError::from(ConflictFault::NotOpened(SealedSecret::ArchivePassword))
                })
            })
            .transpose()
    }
}
