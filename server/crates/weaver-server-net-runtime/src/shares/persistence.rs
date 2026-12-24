// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::encryption::{
    EncryptionKey, decrypt_value, encrypt_secret_for_write,
};
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime, SqlTx};

use super::{ShareConfig, ShareInvalid};
use crate::proxies::Consumer;

// Why the store did not read or save a share.
#[derive(Debug)]
pub enum ShareStoreError {
    // The share as given cannot be saved.
    Invalid(ShareInvalid),
    // The stored password does not open with the instance key, or there is
    // no key to open it with.
    PasswordUnreadable { share: u32 },
    // The password could not be sealed, so nothing was written.
    PasswordNotSealed,
    // A category sends its finished jobs to the share, so it is not deleted.
    InUse { category: String },
    Store(StateError),
}

impl std::fmt::Display for ShareStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(why) => why.fmt(f),
            Self::PasswordUnreadable { share } => {
                write!(f, "cannot decrypt the password of SMB share {share}")
            }
            Self::PasswordNotSealed => f.write_str("cannot encrypt the password of the SMB share"),
            Self::InUse { category } => {
                write!(
                    f,
                    "the category {category} sends its jobs to this SMB share"
                )
            }
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ShareStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(why) => Some(why),
            Self::Store(error) => Some(error),
            Self::PasswordUnreadable { .. } | Self::PasswordNotSealed | Self::InUse { .. } => None,
        }
    }
}

impl From<StateError> for ShareStoreError {
    fn from(error: StateError) -> Self {
        Self::Store(error)
    }
}

impl From<ShareInvalid> for ShareStoreError {
    fn from(why: ShareInvalid) -> Self {
        Self::Invalid(why)
    }
}

pub trait SharesPersistenceQueries {
    // Every saved share, in id order. A password that cannot be opened fails
    // the read; its ciphertext is never answered as the password.
    fn list_shares(&self) -> Result<Vec<ShareConfig>, ShareStoreError>;
    fn share(&self, id: u32) -> Result<Option<ShareConfig>, ShareStoreError>;
    // Every saved share as its settings read, in id order, and one of them.
    // No password is opened, so one that cannot be is no failure.
    fn list_share_settings(&self) -> Result<Vec<SavedShare>, ShareStoreError>;
    fn share_settings(&self, id: u32) -> Result<Option<SavedShare>, ShareStoreError>;
    // Each saved share's id and name, in id order. Reads no password.
    fn share_names(&self) -> Result<Vec<(u32, String)>, StateError>;
    fn share_exists(&self, id: u32) -> Result<bool, StateError>;
    // Saves a new share under an id of its own, whatever id `share` carries,
    // and answers that id.
    fn insert_share(&self, share: &ShareConfig) -> Result<u32, ShareStoreError>;
    // Saves the share over the stored one; one without a password keeps the
    // stored password. Answers whether the share exists.
    fn update_share(&self, share: &ShareConfig) -> Result<bool, ShareStoreError>;
    // Deletes the share and its route together. Answers whether it existed.
    // Refused while a category sends its jobs there.
    fn delete_share(&self, id: u32) -> Result<bool, ShareStoreError>;
}

// A share's settings without its password, and whether it has one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedShare {
    pub share: ShareConfig,
    pub has_password: bool,
}

impl From<StoredShare> for SavedShare {
    fn from(stored: StoredShare) -> Self {
        Self {
            has_password: stored.sealed.is_some(),
            share: stored.share,
        }
    }
}

// A share as its row holds it, the password still sealed.
struct StoredShare {
    share: ShareConfig,
    sealed: Option<String>,
}

impl StoredShare {
    fn from_row(row: &SqlRow) -> Result<Self, StateError> {
        Ok(Self {
            share: ShareConfig {
                id: share_id(row)?,
                name: row.text("name")?,
                host: row.text("host")?,
                port: u16::try_from(row.i64("port")?).map_err(|_| {
                    StateError::Database("SMB share port is outside the supported range".into())
                })?,
                share: row.text("share")?,
                username: row.text("username")?,
                domain: row.text("domain")?,
                password: None,
                require_encryption: row.bool("require_encryption")?,
                verify_uploads: row.bool("verify_uploads")?,
            },
            sealed: row.opt_text("password")?,
        })
    }

    fn open(self, key: Option<&EncryptionKey>) -> Result<ShareConfig, ShareStoreError> {
        let Self { mut share, sealed } = self;
        if let Some(sealed) = sealed {
            let unreadable = ShareStoreError::PasswordUnreadable { share: share.id };
            let Some(key) = key else {
                return Err(unreadable);
            };
            share.password = Some(decrypt_value(key, &sealed).map_err(|_| unreadable)?);
        }
        Ok(share)
    }
}

fn share_id(row: &SqlRow) -> Result<u32, StateError> {
    u32::try_from(row.i64("id")?)
        .map_err(|_| StateError::Database("SMB share id is outside the supported range".into()))
}

// The columns a save writes, in the order both statements name them, without
// the id and the password.
fn setting_args(share: &ShareConfig) -> Vec<SqlArg> {
    vec![
        SqlArg::Text(share.name.clone()),
        SqlArg::Text(share.host.clone()),
        SqlArg::I64(i64::from(share.port)),
        SqlArg::Text(share.share.clone()),
        SqlArg::Text(share.username.clone()),
        SqlArg::Text(share.domain.clone()),
        SqlArg::Bool(share.require_encryption),
        SqlArg::Bool(share.verify_uploads),
    ]
}

async fn name_is_taken(tx: &mut SqlTx<'_>, name: &str, except: i64) -> Result<bool, StateError> {
    Ok(tx
        .fetch_optional(
            "SELECT id FROM smb_shares WHERE name = {} AND id <> {}",
            &[SqlArg::Text(name.to_owned()), SqlArg::I64(except)],
        )
        .await?
        .is_some())
}

// No share has this id: ids start at 1.
const NO_SHARE: i64 = 0;

impl SharesPersistenceQueries for SqlDatabase {
    fn list_shares(&self) -> Result<Vec<ShareConfig>, ShareStoreError> {
        let datastore = self.datastore();
        let stored = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, name, host, port, share, username, domain, password,
                        require_encryption, verify_uploads
                   FROM smb_shares ORDER BY id",
                &[],
            )
            .await?
            .iter()
            .map(StoredShare::from_row)
            .collect::<Result<Vec<_>, _>>()
        })?;
        stored
            .into_iter()
            .map(|stored| stored.open(self.encryption_key()))
            .collect()
    }

    fn share(&self, id: u32) -> Result<Option<ShareConfig>, ShareStoreError> {
        let datastore = self.datastore();
        let stored = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT id, name, host, port, share, username, domain, password,
                        require_encryption, verify_uploads
                   FROM smb_shares WHERE id = {}",
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .as_ref()
            .map(StoredShare::from_row)
            .transpose()
        })?;
        stored
            .map(|stored| stored.open(self.encryption_key()))
            .transpose()
    }

    fn list_share_settings(&self) -> Result<Vec<SavedShare>, ShareStoreError> {
        let datastore = self.datastore();
        Ok(self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, name, host, port, share, username, domain, password,
                        require_encryption, verify_uploads
                   FROM smb_shares ORDER BY id",
                &[],
            )
            .await?
            .iter()
            .map(|row| StoredShare::from_row(row).map(SavedShare::from))
            .collect::<Result<Vec<_>, _>>()
        })?)
    }

    fn share_settings(&self, id: u32) -> Result<Option<SavedShare>, ShareStoreError> {
        let datastore = self.datastore();
        Ok(self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT id, name, host, port, share, username, domain, password,
                        require_encryption, verify_uploads
                   FROM smb_shares WHERE id = {}",
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .as_ref()
            .map(|row| StoredShare::from_row(row).map(SavedShare::from))
            .transpose()
        })?)
    }

    fn share_names(&self) -> Result<Vec<(u32, String)>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, name FROM smb_shares ORDER BY id",
                &[],
            )
            .await?
            .iter()
            .map(|row| Ok((share_id(row)?, row.text("name")?)))
            .collect()
        })
    }

    fn share_exists(&self, id: u32) -> Result<bool, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            Ok(SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT id FROM smb_shares WHERE id = {}",
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .is_some())
        })
    }

    fn insert_share(&self, share: &ShareConfig) -> Result<u32, ShareStoreError> {
        share.validate()?;
        let sealed = encrypt_secret_for_write(self.encryption_key(), &share.password)
            .map_err(|_| ShareStoreError::PasswordNotSealed)?;
        let datastore = self.datastore();
        let name = share.name.clone();
        let settings = setting_args(share);
        let saved: Result<u32, ShareInvalid> = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "insert_smb_share", |tx| {
                let name = name.clone();
                let mut args = settings.clone();
                let sealed = sealed.clone();
                Box::pin(async move {
                    crate::proxies::lock_network(tx).await?;
                    if name_is_taken(tx, &name, NO_SHARE).await? {
                        return Ok(Err(ShareInvalid::NameTaken));
                    }
                    let last = tx
                        .fetch_optional("SELECT MAX(id) AS id FROM smb_shares", &[])
                        .await?
                        .map(|row| row.opt_i64("id"))
                        .transpose()?
                        .flatten()
                        .unwrap_or(NO_SHARE);
                    let id = u32::try_from(last)
                        .ok()
                        .and_then(|last| last.checked_add(1))
                        .ok_or_else(|| {
                            StateError::Database("no SMB share ids remain".to_string())
                        })?;
                    args.push(SqlArg::OptText(sealed));
                    args.push(SqlArg::I64(i64::from(id)));
                    tx.execute(
                        "INSERT INTO smb_shares
                            (name, host, port, share, username, domain, require_encryption,
                             verify_uploads, password, id)
                         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                        &args,
                    )
                    .await?;
                    Ok(Ok(id))
                })
            })
            .await
        })?;
        Ok(saved?)
    }

    fn update_share(&self, share: &ShareConfig) -> Result<bool, ShareStoreError> {
        share.validate()?;
        let sealed = encrypt_secret_for_write(self.encryption_key(), &share.password)
            .map_err(|_| ShareStoreError::PasswordNotSealed)?;
        let datastore = self.datastore();
        let id = i64::from(share.id);
        let name = share.name.clone();
        let mut args = setting_args(share);
        args.push(SqlArg::OptText(sealed));
        args.push(SqlArg::I64(id));
        let saved: Result<bool, ShareInvalid> = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "update_smb_share", |tx| {
                let name = name.clone();
                let args = args.clone();
                Box::pin(async move {
                    crate::proxies::lock_network(tx).await?;
                    if name_is_taken(tx, &name, id).await? {
                        return Ok(Err(ShareInvalid::NameTaken));
                    }
                    let changed = tx
                        .execute(
                            "UPDATE smb_shares
                                SET name = {}, host = {}, port = {}, share = {}, username = {},
                                    domain = {}, require_encryption = {},
                                    verify_uploads = {},
                                    password = COALESCE({}, password)
                              WHERE id = {}",
                            &args,
                        )
                        .await?;
                    Ok(Ok(changed > 0))
                })
            })
            .await
        })?;
        Ok(saved?)
    }

    fn delete_share(&self, id: u32) -> Result<bool, ShareStoreError> {
        let datastore = self.datastore();
        let deleted: Result<bool, String> = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "delete_smb_share", |tx| {
                Box::pin(async move {
                    crate::proxies::lock_network(tx).await?;
                    if let Some(row) = tx
                        .fetch_optional(
                            "SELECT name FROM categories WHERE share_id = {} ORDER BY id LIMIT 1",
                            &[SqlArg::I64(i64::from(id))],
                        )
                        .await?
                    {
                        return Ok(Err(row.text("name")?));
                    }
                    let deleted = tx
                        .execute(
                            "DELETE FROM smb_shares WHERE id = {}",
                            &[SqlArg::I64(i64::from(id))],
                        )
                        .await?;
                    tx.execute(
                        "DELETE FROM proxy_routes WHERE consumer = {}",
                        &[SqlArg::Text(Consumer::Share(id).key())],
                    )
                    .await?;
                    Ok(Ok(deleted > 0))
                })
            })
            .await
        })?;
        deleted.map_err(|category| ShareStoreError::InUse { category })
    }
}
