// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Named secrets: a value the operator types once, stored encrypted, and
// linked by reference from any number of instance inputs, webhooks, search
// sources, RSS feeds and DNS server lists, and from the IP filter's address.
//
// A secret's value never leaves this module except to a run that resolves a
// linked input and to what fills a request with it. Listings carry names and
// where each secret is used, never values.

use std::collections::BTreeMap;
use weaver_server_db::persistence::WriteLabel;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::encryption::{EncryptionKey, decrypt_value, seal_value};
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, is_foreign_key_violation, is_unique_violation,
    max_rows_for_engine, max_rows_for_tx,
};

const MAX_SECRET_NAME_BYTES: usize = 128;
const MAX_SECRET_VALUE_BYTES: usize = 64 * 1024;

pub use crate::reference::{SecretId, SecretRef, SecretUse, SecretUseKind};

// An instance that links a secret.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct SecretUsage {
    pub instance_id: String,
    pub instance_name: String,
}

// A secret as it is listed: everything but its value.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Secret {
    pub id: String,
    pub name: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    // The instances linking it, by instance name.
    pub used_by: Vec<SecretUsage>,
    // Everything linking it, by kind, then by name.
    pub uses: Vec<SecretUse>,
}

// The value of a linked secret.
#[derive(Clone, Eq, PartialEq)]
pub enum SecretValue {
    Open(String),
    // One that the instance key does not open.
    Sealed,
}

impl SecretValue {
    // The value `sealed` holds, as the secrets table keeps it.
    pub fn of_stored(key: Option<&EncryptionKey>, sealed: &str) -> Self {
        key.and_then(|key| decrypt_value(key, sealed).ok())
            .map_or(Self::Sealed, Self::Open)
    }
}

// Never the value itself.
impl std::fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Open(_) => "Open(..)",
            Self::Sealed => "Sealed",
        })
    }
}

// The values of the secrets something links. One that is gone is in none.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct SecretValues(BTreeMap<SecretId, SecretValue>);

impl SecretValues {
    pub fn get(&self, id: &SecretId) -> Option<&SecretValue> {
        self.0.get(id)
    }

    // The value of `id`, when it is there and opens.
    pub fn open(&self, id: &SecretId) -> Option<&str> {
        match self.0.get(id)? {
            SecretValue::Open(value) => Some(value),
            SecretValue::Sealed => None,
        }
    }
}

impl FromIterator<(SecretId, SecretValue)> for SecretValues {
    fn from_iter<T: IntoIterator<Item = (SecretId, SecretValue)>>(values: T) -> Self {
        Self(values.into_iter().collect())
    }
}

// The secrets some names stand for, found in whatever case each is written.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct NamedSecrets(BTreeMap<String, SecretId>);

impl NamedSecrets {
    pub fn id(&self, name: &str) -> Option<SecretId> {
        self.0.get(&secret_name_key(name)).cloned()
    }
}

impl<N: AsRef<str>> FromIterator<(N, SecretId)> for NamedSecrets {
    fn from_iter<T: IntoIterator<Item = (N, SecretId)>>(named: T) -> Self {
        Self(
            named
                .into_iter()
                .map(|(name, id)| (secret_name_key(name.as_ref()), id))
                .collect(),
        )
    }
}

// Why a secret cannot be stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SecretInvalid {
    #[error("secret name must be 1 to 128 bytes without control characters")]
    Name,
    #[error("secret value is invalid")]
    Value,
    #[error("an encryption key is required to store a secret")]
    NoKey,
}

#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    #[error(transparent)]
    Invalid(SecretInvalid),
    #[error("a secret with that name already exists")]
    NameTaken,
    #[error("the secret is used by {}", in_use_names(.0))]
    InUse(Vec<SecretUse>),
    #[error("secret does not exist")]
    NotFound,
    #[error(transparent)]
    Storage(#[from] StateError),
}

fn in_use_names(uses: &[SecretUse]) -> String {
    if uses.is_empty() {
        return "a script job, a webhook, a search source, an RSS feed, a DNS server list or the IP filter".to_string();
    }
    uses.iter()
        .map(|usage| usage.name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

// The form a name is compared in: names that differ only by case are one
// name.
pub fn secret_name_key(name: &str) -> String {
    name.to_lowercase()
}

fn valid_name(name: &str) -> Result<String, SecretError> {
    let name = name.trim();
    if name.is_empty() || name.len() > MAX_SECRET_NAME_BYTES || name.chars().any(char::is_control) {
        return Err(SecretError::Invalid(SecretInvalid::Name));
    }
    Ok(name.to_string())
}

fn valid_value(value: &str) -> Result<(), SecretError> {
    if value.len() > MAX_SECRET_VALUE_BYTES || value.contains('\0') {
        return Err(SecretError::Invalid(SecretInvalid::Value));
    }
    Ok(())
}

// How a change inside a transaction came out.
enum Outcome {
    Done,
    NotFound,
    NameTaken,
    InUse(Vec<SecretUse>),
}

// What links secrets: `secret_id`, `owner_id` and `owner_name` of each link of
// one kind, of every secret or of the `one` that is bound.
fn uses_sql(kind: SecretUseKind, one: bool) -> String {
    let links = match kind {
        SecretUseKind::ScriptJob => {
            "SELECT DISTINCT l.secret_id AS secret_id, o.id AS owner_id, o.name AS owner_name
               FROM (SELECT instance_id, secret_id FROM script_instance_inputs
                     UNION
                     SELECT instance_id, secret_id FROM script_instance_input_secrets) l
               JOIN script_instances o ON o.id = l.instance_id
              WHERE l.secret_id "
        }
        SecretUseKind::Webhook => {
            "SELECT DISTINCT l.secret_id AS secret_id, CAST(o.id AS TEXT) AS owner_id,
                    o.name AS owner_name
               FROM webhook_secrets l
               JOIN webhooks o ON o.id = l.webhook_id
              WHERE l.secret_id "
        }
        SecretUseKind::SearchSource => {
            "SELECT DISTINCT l.secret_id AS secret_id, CAST(o.id AS TEXT) AS owner_id,
                    o.name AS owner_name
               FROM search_source_secrets l
               JOIN cross_seed_search_sources o ON o.id = l.search_source_id
              WHERE l.secret_id "
        }
        SecretUseKind::RssFeed => {
            "SELECT DISTINCT l.secret_id AS secret_id, CAST(o.id AS TEXT) AS owner_id,
                    o.name AS owner_name
               FROM rss_feed_secrets l
               JOIN rss_feeds o ON o.id = l.feed_id
              WHERE l.secret_id "
        }
        SecretUseKind::DnsServerList => {
            "SELECT l.secret_id AS secret_id, CAST(o.id AS TEXT) AS owner_id,
                    o.name AS owner_name
               FROM dns_server_list_secrets l
               JOIN dns_server_lists o ON o.id = l.server_list_id
              WHERE l.secret_id "
        }
        // The one setting that links any.
        SecretUseKind::IpFilter => {
            "SELECT l.secret_id AS secret_id, l.setting_key AS owner_id,
                    'IP filter' AS owner_name
               FROM setting_secrets l
              WHERE l.secret_id "
        }
    };
    format!("{links}{}", if one { "= {}" } else { "IS NOT NULL" })
}

fn use_of(kind: SecretUseKind, row: &SqlRow) -> Result<SecretUse, StateError> {
    Ok(SecretUse {
        kind,
        id: row.text("owner_id")?,
        name: row.text("owner_name")?,
    })
}

fn sort_uses(uses: &mut [SecretUse]) {
    uses.sort_by(|a, b| {
        (a.kind, a.name.to_lowercase(), &a.id).cmp(&(b.kind, b.name.to_lowercase(), &b.id))
    });
}

trait PostProcessingSecretsLocalQueries {
    fn seal_secret(&self, value: &str) -> Result<String, SecretError>;
    fn finish(&self, outcome: Outcome, id: &str) -> Result<Secret, SecretError>;
}

impl PostProcessingSecretsLocalQueries for SqlDatabase {
    fn seal_secret(&self, value: &str) -> Result<String, SecretError> {
        valid_value(value)?;
        let key = self
            .encryption_key()
            .ok_or(SecretError::Invalid(SecretInvalid::NoKey))?;
        seal_value(key, value).map_err(|error| SecretError::Storage(error.into()))
    }

    fn finish(&self, outcome: Outcome, id: &str) -> Result<Secret, SecretError> {
        match outcome {
            Outcome::Done => self.secret(id)?.ok_or(SecretError::NotFound),
            Outcome::NotFound => Err(SecretError::NotFound),
            Outcome::NameTaken => Err(SecretError::NameTaken),
            Outcome::InUse(uses) => Err(SecretError::InUse(uses)),
        }
    }
}

pub trait PostProcessingSecretsQueries {
    fn secrets(&self) -> Result<Vec<Secret>, StateError>;
    fn secret(&self, id: &str) -> Result<Option<Secret>, StateError>;
    fn secret_usages(&self) -> Result<BTreeMap<String, Vec<SecretUsage>>, StateError>;
    fn secret_uses(&self) -> Result<BTreeMap<SecretId, Vec<SecretUse>>, StateError>;
    fn secrets_named(&self, names: &[&str]) -> Result<NamedSecrets, StateError>;
    fn secret_names(&self, ids: &[SecretId]) -> Result<BTreeMap<SecretId, String>, StateError>;
    fn secret_values(&self, ids: &[SecretId]) -> Result<SecretValues, StateError>;
    fn create_secret(&self, name: &str, value: &str) -> Result<Secret, SecretError>;
    fn update_secret(
        &self,
        id: &str,
        name: Option<&str>,
        value: Option<&str>,
    ) -> Result<Secret, SecretError>;
    fn delete_secret(&self, id: &str) -> Result<(), SecretError>;
}

impl PostProcessingSecretsQueries for SqlDatabase {
    // Every secret, by name, with what links it. Values are never read.
    fn secrets(&self) -> Result<Vec<Secret>, StateError> {
        let mut uses = self.secret_uses()?;
        let datastore = self.datastore();
        let rows = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, name, created_at_ms, updated_at_ms FROM secrets
                  ORDER BY name_key, id",
                &[],
            )
            .await
        })?;
        rows.into_iter()
            .map(|row| {
                let id = row.text("id")?;
                let uses = uses.remove(&SecretId::new(id.as_str())).unwrap_or_default();
                Ok(Secret {
                    used_by: script_jobs(&uses),
                    uses,
                    name: row.text("name")?,
                    created_at_ms: row.i64("created_at_ms")?,
                    updated_at_ms: row.i64("updated_at_ms")?,
                    id,
                })
            })
            .collect()
    }

    fn secret(&self, id: &str) -> Result<Option<Secret>, StateError> {
        Ok(self.secrets()?.into_iter().find(|secret| secret.id == id))
    }

    // For each secret an instance links, those that do, by instance name.
    fn secret_usages(&self) -> Result<BTreeMap<String, Vec<SecretUsage>>, StateError> {
        Ok(self
            .secret_uses()?
            .into_iter()
            .map(|(id, uses)| (id.into_string(), script_jobs(&uses)))
            .filter(|(_, usages)| !usages.is_empty())
            .collect())
    }

    // For each linked secret, everything that links it: one read a kind.
    fn secret_uses(&self) -> Result<BTreeMap<SecretId, Vec<SecretUse>>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let mut uses = BTreeMap::<SecretId, Vec<SecretUse>>::new();
            for kind in SecretUseKind::ALL {
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &uses_sql(kind, false), &[])
                    .await?
                {
                    uses.entry(SecretId::new(row.text("secret_id")?))
                        .or_default()
                        .push(use_of(kind, &row)?);
                }
            }
            for uses in uses.values_mut() {
                sort_uses(uses);
            }
            Ok(uses)
        })
    }

    // The secrets among `names`, whatever their case.
    fn secrets_named(&self, names: &[&str]) -> Result<NamedSecrets, StateError> {
        let mut keys: Vec<_> = names.iter().map(|name| secret_name_key(name)).collect();
        keys.sort_unstable();
        keys.dedup();
        rows_among(
            self,
            "SELECT id, name_key FROM secrets WHERE name_key IN",
            keys,
        )?
        .iter()
        .map(|row| Ok((row.text("name_key")?, SecretId::new(row.text("id")?))))
        .collect()
    }

    fn secret_names(&self, ids: &[SecretId]) -> Result<BTreeMap<SecretId, String>, StateError> {
        rows_among(
            self,
            "SELECT id, name FROM secrets WHERE id IN",
            distinct(ids),
        )?
        .iter()
        .map(|row| Ok((SecretId::new(row.text("id")?), row.text("name")?)))
        .collect()
    }

    // What the secrets among `ids` hold, for what fills a request with them.
    fn secret_values(&self, ids: &[SecretId]) -> Result<SecretValues, StateError> {
        let key = self.encryption_key();
        rows_among(
            self,
            "SELECT id, value FROM secrets WHERE id IN",
            distinct(ids),
        )?
        .iter()
        .map(|row| {
            let value = SecretValue::of_stored(key, &row.text("value")?);
            Ok((SecretId::new(row.text("id")?), value))
        })
        .collect()
    }

    fn create_secret(&self, name: &str, value: &str) -> Result<Secret, SecretError> {
        let name = valid_name(name)?;
        let sealed = self.seal_secret(value)?;
        let mut entropy = [0_u8; 12];
        getrandom::fill(&mut entropy)
            .map_err(|error| SecretError::Storage(StateError::Database(error.into())))?;
        let id = hex::encode(entropy);
        let datastore = self.datastore();
        let now = jiff::Timestamp::now().as_millisecond();
        let created = id.clone();
        let outcome = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::CreateSecret, |tx| {
                let (id, name, sealed) = (id.clone(), name.clone(), sealed.clone());
                Box::pin(async move {
                    if name_taken_tx(tx, &name, None).await? {
                        return Ok(Outcome::NameTaken);
                    }
                    tx.execute(
                        "INSERT INTO secrets
                            (id, name, name_key, value, created_at_ms, updated_at_ms)
                         VALUES ({}, {}, {}, {}, {}, {})",
                        &[
                            SqlArg::Text(id),
                            SqlArg::Text(name.clone()),
                            SqlArg::Text(secret_name_key(&name)),
                            SqlArg::Text(sealed),
                            SqlArg::I64(now),
                            SqlArg::I64(now),
                        ],
                    )
                    .await?;
                    Ok(Outcome::Done)
                })
            })
            .await
        });
        self.finish(name_race_outcome(outcome)?, &created)
    }

    // Rename a secret, give it a new value, or both. A run started after
    // this resolves the new value.
    fn update_secret(
        &self,
        id: &str,
        name: Option<&str>,
        value: Option<&str>,
    ) -> Result<Secret, SecretError> {
        let name = name.map(valid_name).transpose()?;
        let sealed = value.map(|value| self.seal_secret(value)).transpose()?;
        let datastore = self.datastore();
        let now = jiff::Timestamp::now().as_millisecond();
        let target = id.to_string();
        let outcome = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UpdateSecret, |tx| {
                let (id, name, sealed) = (target.clone(), name.clone(), sealed.clone());
                Box::pin(async move {
                    if tx
                        .fetch_optional(
                            "SELECT id FROM secrets WHERE id = {}",
                            &[SqlArg::Text(id.clone())],
                        )
                        .await?
                        .is_none()
                    {
                        return Ok(Outcome::NotFound);
                    }
                    if let Some(name) = &name {
                        if name_taken_tx(tx, name, Some(&id)).await? {
                            return Ok(Outcome::NameTaken);
                        }
                        tx.execute(
                            "UPDATE secrets SET name = {}, name_key = {}, updated_at_ms = {}
                              WHERE id = {}",
                            &[
                                SqlArg::Text(name.clone()),
                                SqlArg::Text(secret_name_key(name)),
                                SqlArg::I64(now),
                                SqlArg::Text(id.clone()),
                            ],
                        )
                        .await?;
                    }
                    if let Some(sealed) = sealed {
                        tx.execute(
                            "UPDATE secrets SET value = {}, updated_at_ms = {} WHERE id = {}",
                            &[SqlArg::Text(sealed), SqlArg::I64(now), SqlArg::Text(id)],
                        )
                        .await?;
                    }
                    Ok(Outcome::Done)
                })
            })
            .await
        });
        self.finish(name_race_outcome(outcome)?, id)
    }

    // Remove a secret. Refused while anything links it.
    fn delete_secret(&self, id: &str) -> Result<(), SecretError> {
        let datastore = self.datastore();
        let target = id.to_string();
        let outcome = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DeleteSecret, |tx| {
                let id = target.clone();
                Box::pin(async move {
                    let mut uses = Vec::new();
                    for kind in SecretUseKind::ALL {
                        for row in tx
                            .fetch_all(&uses_sql(kind, true), &[SqlArg::Text(id.clone())])
                            .await?
                        {
                            uses.push(use_of(kind, &row)?);
                        }
                    }
                    if !uses.is_empty() {
                        sort_uses(&mut uses);
                        return Ok(Outcome::InUse(uses));
                    }
                    let deleted = tx
                        .execute("DELETE FROM secrets WHERE id = {}", &[SqlArg::Text(id)])
                        .await?;
                    Ok(if deleted == 0 {
                        Outcome::NotFound
                    } else {
                        Outcome::Done
                    })
                })
            })
            .await
        });
        let outcome = match outcome {
            Ok(outcome) => outcome,
            // Something linked the secret between the check and the delete; the
            // foreign key refused it. Name whatever links it now.
            Err(error) if is_foreign_key_violation(&error) => Outcome::InUse(
                self.secret_uses()?
                    .remove(&SecretId::new(id))
                    .unwrap_or_default(),
            ),
            Err(error) => return Err(error.into()),
        };
        match outcome {
            Outcome::Done => Ok(()),
            Outcome::NotFound => Err(SecretError::NotFound),
            Outcome::NameTaken => Err(SecretError::NameTaken),
            Outcome::InUse(uses) => Err(SecretError::InUse(uses)),
        }
    }
}

// The instances among `uses`.
fn script_jobs(uses: &[SecretUse]) -> Vec<SecretUsage> {
    uses.iter()
        .filter(|usage| usage.kind == SecretUseKind::ScriptJob)
        .map(|usage| SecretUsage {
            instance_id: usage.id.clone(),
            instance_name: usage.name.clone(),
        })
        .collect()
}

fn distinct(ids: &[SecretId]) -> Vec<String> {
    let mut ids: Vec<_> = ids.iter().map(|id| id.as_str().to_owned()).collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

// The rows of `select`, which ends in `IN`, among `keys`: one statement for
// as many as it may bind, and none for none.
fn rows_among(
    db: &SqlDatabase,
    select: &'static str,
    keys: Vec<String>,
) -> Result<Vec<SqlRow>, StateError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let mut rows = Vec::with_capacity(keys.len());
        for keys in keys.chunks(max_rows_for_engine(datastore.engine(), 1)) {
            let binds = vec!["{}"; keys.len()].join(", ");
            let args: Vec<_> = keys.iter().cloned().map(SqlArg::Text).collect();
            rows.extend(
                SqlRuntime::fetch_all(datastore.read_exec(), &format!("{select} ({binds})"), &args)
                    .await?,
            );
        }
        Ok(rows)
    })
}

// A name write that lost a race to another with the same name hits the
// unique index on `name_key`: that is the name being taken, not a failure.
fn name_race_outcome(result: Result<Outcome, StateError>) -> Result<Outcome, SecretError> {
    match result {
        Ok(outcome) => Ok(outcome),
        Err(error) if is_unique_violation(&error) => Ok(Outcome::NameTaken),
        Err(error) => Err(error.into()),
    }
}

// Whether every id names a stored secret, read inside `tx`.
pub async fn secrets_exist_tx(tx: &mut SqlTx<'_>, ids: &[String]) -> Result<bool, StateError> {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    for chunk in ids.chunks(max_rows_for_tx(tx, 1)) {
        let listed = vec!["{}"; chunk.len()].join(", ");
        let args: Vec<_> = chunk.iter().cloned().map(SqlArg::Text).collect();
        let sql = format!("SELECT COUNT(*) AS found FROM secrets WHERE id IN ({listed})");
        let found = match tx.fetch_optional(&sql, &args).await? {
            Some(row) => row.i64("found")?,
            None => 0,
        };
        if usize::try_from(found).ok() != Some(chunk.len()) {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn name_taken_tx(
    tx: &mut SqlTx<'_>,
    name: &str,
    except: Option<&str>,
) -> Result<bool, StateError> {
    Ok(tx
        .fetch_optional(
            "SELECT id FROM secrets WHERE name_key = {}",
            &[SqlArg::Text(secret_name_key(name))],
        )
        .await?
        .map(|row| row.text("id"))
        .transpose()?
        .is_some_and(|found| Some(found.as_str()) != except))
}
