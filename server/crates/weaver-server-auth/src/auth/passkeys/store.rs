// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The `passkeys` table. The saved credential is read only by the sign-in that
// names it.

use scryer_media_auth::passkey::Passkey;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime, is_unique_violation};
use weaver_server_db::persistence::store_fault::ConflictFault;

use super::{MAX_PASSKEYS, PasskeyError, PasskeyRefusal};

// How `credential` is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CredentialFormat {
    Json,
}

impl CredentialFormat {
    const fn stored(self) -> i64 {
        match self {
            Self::Json => 1,
        }
    }

    const fn from_stored(value: i64) -> Option<Self> {
        match value {
            1 => Some(Self::Json),
            _ => None,
        }
    }
}

// A credential id has at most 1023 bytes and an ES256 key under 100.
const MAX_CREDENTIAL_BYTES: usize = 4 * 1024;

// A passkey as the operator's list shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredPasskey {
    pub id: i64,
    pub name: String,
    // The host it signs in on.
    pub rp_id: String,
    pub created_at: i64,
    pub last_used_at: Option<i64>,
}

pub(super) struct NewPasskey {
    pub(super) name: String,
    pub(super) rp_id: String,
    pub(super) user_handle: Vec<u8>,
    pub(super) passkey: Passkey,
    pub(super) now: i64,
}

pub(super) struct KnownPasskey {
    pub(super) id: i64,
    pub(super) rp_id: String,
    pub(super) user_handle: Vec<u8>,
    pub(super) passkey: Passkey,
}

// What a new passkey for a host has to know of the ones it has.
pub(super) struct ExistingPasskey {
    pub(super) credential_id: Vec<u8>,
    pub(super) user_handle: Vec<u8>,
}

pub(super) fn count(db: &Database) -> Result<u32, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT COUNT(*) AS passkeys FROM passkeys",
            &[],
        )
        .await?
        .map_or(Ok(0), |row| counted(&row))
    })
}

pub(super) fn any_for(db: &Database, rp_id: &str) -> Result<bool, StateError> {
    let datastore = db.datastore();
    let args = [SqlArg::Text(rp_id.to_string())];
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT id FROM passkeys WHERE rp_id = {} ORDER BY id LIMIT 1",
            &args,
        )
        .await
        .map(|row| row.is_some())
    })
}

pub(super) fn for_registration(
    db: &Database,
    rp_id: &str,
) -> Result<Vec<ExistingPasskey>, StateError> {
    let datastore = db.datastore();
    let args = [
        SqlArg::Text(rp_id.to_string()),
        SqlArg::I64(i64::from(MAX_PASSKEYS)),
    ];
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT credential_id, user_handle FROM passkeys
             WHERE rp_id = {} ORDER BY id LIMIT {}",
            &args,
        )
        .await?
        .iter()
        .map(|row| {
            Ok(ExistingPasskey {
                credential_id: row.bytes("credential_id")?,
                user_handle: row.bytes("user_handle")?,
            })
        })
        .collect()
    })
}

pub(super) fn by_credential(
    db: &Database,
    credential_id: &[u8],
) -> Result<Option<KnownPasskey>, StateError> {
    let datastore = db.datastore();
    let args = [SqlArg::Bytes(credential_id.to_vec())];
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT id, rp_id, user_handle, credential_format, credential
             FROM passkeys WHERE credential_id = {}",
            &args,
        )
        .await?
        .map(|row| {
            Ok(KnownPasskey {
                id: row.i64("id")?,
                rp_id: row.text("rp_id")?,
                user_handle: row.bytes("user_handle")?,
                passkey: decode(row.i64("credential_format")?, &row.bytes("credential")?)?,
            })
        })
        .transpose()
    })
}

pub(super) fn insert(db: &Database, new: NewPasskey) -> Result<StoredPasskey, PasskeyError> {
    let args = [
        SqlArg::Bytes(new.passkey.cred_id().clone()),
        SqlArg::Text(new.name.clone()),
        SqlArg::Text(new.rp_id.clone()),
        SqlArg::Bytes(new.user_handle),
        SqlArg::I64(new.now),
        SqlArg::I64(CredentialFormat::Json.stored()),
        SqlArg::Bytes(encode(&new.passkey)?),
    ];
    let datastore = db.datastore();
    let inserted = db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::AddPasskey, |tx| {
            let args = args.clone();
            Box::pin(async move {
                let held = tx
                    .fetch_optional("SELECT COUNT(*) AS passkeys FROM passkeys", &[])
                    .await?
                    .map_or(Ok(0), |row| counted(&row))?;
                if held >= MAX_PASSKEYS {
                    return Ok(None);
                }
                tx.fetch_optional(
                    "INSERT INTO passkeys (credential_id, name, rp_id, user_handle, created_at,
                         credential_format, credential)
                     VALUES ({}, {}, {}, {}, {}, {}, {}) RETURNING id",
                    &args,
                )
                .await?
                .map(|row| row.i64("id"))
                .transpose()
            })
        })
        .await
    });
    match inserted {
        Ok(Some(id)) => Ok(StoredPasskey {
            id,
            name: new.name,
            rp_id: new.rp_id,
            created_at: new.now,
            last_used_at: None,
        }),
        Ok(None) => Err(PasskeyRefusal::TooMany.into()),
        Err(error) if is_unique_violation(&error) => Err(PasskeyRefusal::AlreadyAdded.into()),
        Err(error) => Err(error.into()),
    }
}

// False when the passkey was removed in the meantime.
pub(super) fn update_after_sign_in(
    db: &Database,
    id: i64,
    passkey: &Passkey,
    now: i64,
) -> Result<bool, StateError> {
    let args = [
        SqlArg::I64(CredentialFormat::Json.stored()),
        SqlArg::Bytes(encode(passkey)?),
        SqlArg::I64(now),
        SqlArg::I64(id),
    ];
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "UPDATE passkeys SET credential_format = {}, credential = {}, last_used_at = {}
             WHERE id = {}",
            &args,
        )
        .await
        .map(|updated| updated > 0)
    })
}

pub(super) fn list(
    db: &Database,
    limit: u32,
    offset: u32,
) -> Result<Vec<StoredPasskey>, StateError> {
    let datastore = db.datastore();
    let args = [
        SqlArg::I64(i64::from(limit)),
        SqlArg::I64(i64::from(offset)),
    ];
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT id, name, rp_id, created_at, last_used_at FROM passkeys
             ORDER BY id DESC LIMIT {} OFFSET {}",
            &args,
        )
        .await?
        .iter()
        .map(listed)
        .collect()
    })
}

pub(super) fn rename(
    db: &Database,
    id: i64,
    name: &str,
) -> Result<Option<StoredPasskey>, StateError> {
    let datastore = db.datastore();
    let args = [SqlArg::Text(name.to_string()), SqlArg::I64(id)];
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::RenamePasskey, |tx| {
            let args = args.clone();
            Box::pin(async move {
                tx.fetch_optional(
                    "UPDATE passkeys SET name = {} WHERE id = {}
                     RETURNING id, name, rp_id, created_at, last_used_at",
                    &args,
                )
                .await?
                .map(|row| listed(&row))
                .transpose()
            })
        })
        .await
    })
}

pub(super) fn delete(db: &Database, id: i64) -> Result<bool, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "DELETE FROM passkeys WHERE id = {}",
            &[SqlArg::I64(id)],
        )
        .await
        .map(|deleted| deleted > 0)
    })
}

fn listed(row: &SqlRow) -> Result<StoredPasskey, StateError> {
    Ok(StoredPasskey {
        id: row.i64("id")?,
        name: row.text("name")?,
        rp_id: row.text("rp_id")?,
        created_at: row.i64("created_at")?,
        last_used_at: row.opt_i64("last_used_at")?,
    })
}

fn counted(row: &SqlRow) -> Result<u32, StateError> {
    Ok(u32::try_from(row.i64("passkeys")?).unwrap_or(u32::MAX))
}

fn encode(passkey: &Passkey) -> Result<Vec<u8>, StateError> {
    match weaver_json::to_vec(passkey) {
        Ok(bytes) if bytes.len() <= MAX_CREDENTIAL_BYTES => Ok(bytes),
        Ok(_) => Err(StateError::from(ConflictFault::PasskeyTooLarge)),
        Err(_) => Err(StateError::from(ConflictFault::PasskeyUnwritable)),
    }
}

fn decode(format: i64, bytes: &[u8]) -> Result<Passkey, StateError> {
    match CredentialFormat::from_stored(format) {
        Some(CredentialFormat::Json) => weaver_json::from_slice(bytes).ok(),
        None => None,
    }
    .ok_or_else(|| StateError::from(ConflictFault::PasskeyUnreadable))
}
