// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::security::CallerScope;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};
use weaver_server_db::persistence::{ApiKeyStoreFault, StateError};

// A row in the `api_keys` table.
#[derive(Debug, Clone)]
pub struct ApiKeyRow {
    pub id: i64,
    pub name: String,
    pub scope: CallerScope,
    pub created_at: i64,
    pub last_used_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiKeyAuthRow {
    pub key_hash: [u8; 32],
    pub id: i64,
    pub scope: CallerScope,
}

pub trait AuthApiKeysQueries {
    fn insert_api_key(
        &self,
        name: &str,
        key_hash: &[u8; 32],
        scope: CallerScope,
    ) -> Result<i64, StateError>;
    fn lookup_api_key(&self, key_hash: &[u8; 32]) -> Result<Option<ApiKeyRow>, StateError>;
    fn list_api_keys(&self) -> Result<Vec<ApiKeyRow>, StateError>;
    fn list_api_key_auth_rows(&self) -> Result<Vec<ApiKeyAuthRow>, StateError>;
    fn delete_api_key(&self, id: i64) -> Result<bool, StateError>;
    fn touch_api_key_last_used(&self, id: i64, now: i64) -> Result<(), StateError>;
}

impl AuthApiKeysQueries for Database {
    // Insert a new API key. Returns the new row ID.
    fn insert_api_key(
        &self,
        name: &str,
        key_hash: &[u8; 32],
        scope: CallerScope,
    ) -> Result<i64, StateError> {
        let datastore = self.datastore();
        let name = name.to_string();
        let key_hash = key_hash.to_vec();
        let scope = stored_scope(scope)?;
        let created_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        self.run_sql_blocking(async move {
            // Autocommit INSERT ... RETURNING: use the write-path helper so an
            // ambiguous connection drop is not retried (which would duplicate the
            // api_keys row), unlike the read-path `fetch_optional`.
            let row = SqlRuntime::execute_returning(
                datastore.write_exec(),
                "INSERT INTO api_keys (name, key_hash, scope, created_at)
                 VALUES ({}, {}, {}, {})
                 RETURNING id",
                &[
                    SqlArg::Text(name),
                    SqlArg::OptBytes(Some(key_hash)),
                    SqlArg::Text(scope.to_string()),
                    SqlArg::I64(created_at),
                ],
            )
            .await?
            .ok_or_else(|| StateError::Database("api key insert returned no id".to_string()))?;
            row.i64("id")
        })
    }

    // Look up an API key by its SHA-256 hash. A key whose stored scope is not
    // a known one is `ApiKeyStoreFault::UnknownScope`: it has no scope to run
    // with, so its caller refuses it.
    fn lookup_api_key(&self, key_hash: &[u8; 32]) -> Result<Option<ApiKeyRow>, StateError> {
        let datastore = self.datastore();
        let key_hash = key_hash.to_vec();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT id, name, scope, created_at, last_used_at
                   FROM api_keys WHERE key_hash = {}",
                &[SqlArg::OptBytes(Some(key_hash))],
            )
            .await?
            .map(|row| api_key_row_from_sql(&row))
            .transpose()
        })
    }

    // List all API keys (without hashes). A key with an unknown stored scope
    // is refused at every use, and is left out with a warning.
    fn list_api_keys(&self) -> Result<Vec<ApiKeyRow>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, name, scope, created_at, last_used_at
                   FROM api_keys ORDER BY created_at DESC",
                &[],
            )
            .await?;
            known_scopes(rows, api_key_row_from_sql)
        })
    }

    fn list_api_key_auth_rows(&self) -> Result<Vec<ApiKeyAuthRow>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT key_hash, id, scope FROM api_keys",
                &[],
            )
            .await?;
            known_scopes(rows, |row| {
                let key_hash_bytes = row.opt_bytes("key_hash")?.ok_or_else(|| {
                    StateError::Database("api key hash cannot be NULL".to_string())
                })?;
                let key_hash = <[u8; 32]>::try_from(key_hash_bytes.as_slice()).map_err(|_| {
                    StateError::Database("api key hash must be 32 bytes".to_string())
                })?;
                Ok(ApiKeyAuthRow {
                    key_hash,
                    id: row.i64("id")?,
                    scope: scope_from_stored(&row.text("scope")?)?,
                })
            })
        })
    }

    // Delete an API key by ID. Returns true if a row was deleted.
    fn delete_api_key(&self, id: i64) -> Result<bool, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "DELETE FROM api_keys WHERE id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            Ok(changed > 0)
        })
    }

    // Update last_used_at timestamp for an API key.
    fn touch_api_key_last_used(&self, id: i64, now: i64) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE api_keys SET last_used_at = {} WHERE id = {}",
                &[SqlArg::I64(now), SqlArg::I64(id)],
            )
            .await?;
            Ok(())
        })
    }
}

// `api_keys.scope` as a scope. `integration` is the column's first value and
// still its default; it is a control key.
fn scope_from_stored(stored: &str) -> Result<CallerScope, ApiKeyStoreFault> {
    match stored {
        "read" => Ok(CallerScope::Read),
        "control" | "integration" => Ok(CallerScope::Control),
        "admin" => Ok(CallerScope::Admin),
        _ => Err(ApiKeyStoreFault::UnknownScope),
    }
}

// A scope as `api_keys.scope` holds it. A key is never given the scope of a
// local caller or a script run.
fn stored_scope(scope: CallerScope) -> Result<&'static str, ApiKeyStoreFault> {
    match scope {
        CallerScope::Read => Ok("read"),
        CallerScope::Control => Ok("control"),
        CallerScope::Admin => Ok("admin"),
        CallerScope::Local | CallerScope::ScriptRun => Err(ApiKeyStoreFault::ScopeNotForKeys),
    }
}

// The rows `read` takes, without those of an unknown scope: one such key
// neither stops the others from loading nor is let in.
fn known_scopes<T>(
    rows: Vec<SqlRow>,
    read: impl Fn(&SqlRow) -> Result<T, StateError>,
) -> Result<Vec<T>, StateError> {
    let mut known = Vec::new();
    for row in rows {
        match read(&row) {
            Ok(value) => known.push(value),
            Err(StateError::ApiKey(ApiKeyStoreFault::UnknownScope)) => {
                tracing::warn!(
                    id = row.i64("id")?,
                    "an API key's stored scope is not a known one; the key is refused"
                );
            }
            Err(error) => return Err(error),
        }
    }
    Ok(known)
}

fn api_key_row_from_sql(row: &SqlRow) -> Result<ApiKeyRow, StateError> {
    Ok(ApiKeyRow {
        id: row.i64("id")?,
        name: row.text("name")?,
        scope: scope_from_stored(&row.text("scope")?)?,
        created_at: row.i64("created_at")?,
        last_used_at: row.opt_i64("last_used_at")?,
    })
}
