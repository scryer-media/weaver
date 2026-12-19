// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An owner's attributes, kept as rows of `(owner, position, key, value)` in
// the order the owner holds them, duplicates included. A list is read for a
// page of owners in one statement per bind-safe chunk, and written from the
// first position that changed: an append deletes nothing and writes only
// the rows it adds.

use std::collections::HashMap;

use super::StateError;
use super::sql_runtime::{SqlArg, SqlRuntime, SqlTx, StoreDatastore, max_rows_for_engine};
use super::sql_runtime::{SqlEngine, SqlExec};

// One table of attribute rows and the column that names their owner.
#[derive(Debug, Clone, Copy)]
pub struct AttributeTable {
    pub table: &'static str,
    pub owner: &'static str,
}

// Active usenet jobs and torrents: one job id space.
pub const JOB_ATTRIBUTES: AttributeTable = AttributeTable {
    table: "job_attributes",
    owner: "job_id",
};

// Finished jobs: their rows also hold whether each pair is public and the
// job's finish time, which the history writer sets; read like any other.
pub const JOB_HISTORY_ATTRIBUTES: AttributeTable = AttributeTable {
    table: "job_history_attributes",
    owner: "job_id",
};

// The attributes a feed gives the jobs it adds.
pub const RSS_FEED_ATTRIBUTES: AttributeTable = AttributeTable {
    table: "rss_feed_attributes",
    owner: "feed_id",
};

// The attributes a rule gives the jobs it adds.
pub const RSS_RULE_ATTRIBUTES: AttributeTable = AttributeTable {
    table: "rss_rule_attributes",
    owner: "rule_id",
};

// The attributes a parked duplicate candidate's job is added with on its
// promotion; they go with the candidate. One row per attribute (position,
// key, value). Only promotion reads them, so they go when history retention
// prunes the job's entry (the candidate itself stays), when an operator
// deletes the entry, or when the job's identity is forgotten.
pub const SEMANTIC_DUPLICATE_CANDIDATE_ATTRIBUTES: AttributeTable = AttributeTable {
    table: "semantic_duplicate_candidate_attributes",
    owner: "job_id",
};

// An attribute row as stored: its position in the owner's list, key, value.
pub type AttributeRow = (i64, String, String);

// Where a read runs: the store's read connection, or the transaction a
// write is in.
pub enum AttributeReader<'a, 'db> {
    Store(&'a StoreDatastore),
    Tx(&'a mut SqlTx<'db>),
}

impl<'db> AttributeReader<'_, 'db> {
    // The same reader, for one more read.
    pub fn reborrow(&mut self) -> AttributeReader<'_, 'db> {
        match self {
            Self::Store(store) => AttributeReader::Store(store),
            Self::Tx(tx) => AttributeReader::Tx(tx),
        }
    }

    pub fn engine(&self) -> SqlEngine {
        match self {
            Self::Store(store) => store.engine(),
            Self::Tx(SqlTx::Sqlite(_)) => SqlEngine::Sqlite,
            Self::Tx(SqlTx::Postgres(_)) => SqlEngine::Postgres,
        }
    }

    // Every row the statement reads.
    pub async fn fetch_all(
        &mut self,
        sql: &str,
        args: &[SqlArg],
    ) -> Result<Vec<super::sql_runtime::SqlRow>, StateError> {
        match self {
            Self::Store(store) => SqlRuntime::fetch_all(store.read_exec(), sql, args).await,
            Self::Tx(tx) => SqlRuntime::fetch_all(SqlExec::Tx(tx), sql, args).await,
        }
    }
}

pub fn binds(count: usize) -> String {
    vec!["{}"; count].join(", ")
}

impl AttributeTable {
    // The statements that read `owners`' rows: one per bind-safe chunk.
    pub fn reads(&self, engine: SqlEngine, owners: &[i64]) -> Vec<(String, Vec<SqlArg>)> {
        owners
            .chunks(max_rows_for_engine(engine, 1))
            .map(|chunk| {
                let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                let sql = if chunk.len() == 1 {
                    format!(
                        "SELECT {owner} AS owner, position, key, value FROM {table} \
                         WHERE {owner} = {{}} ORDER BY position",
                        owner = self.owner,
                        table = self.table,
                    )
                } else {
                    format!(
                        "SELECT {owner} AS owner, position, key, value FROM {table} \
                         WHERE {owner} IN ({ids}) ORDER BY {owner}, position",
                        owner = self.owner,
                        table = self.table,
                        ids = binds(chunk.len()),
                    )
                };
                (sql, args)
            })
            .collect()
    }

    // The rows of each of `owners` that has any, in position order. One
    // statement per bind-safe chunk of owners.
    pub async fn load(
        &self,
        mut reader: AttributeReader<'_, '_>,
        owners: &[i64],
    ) -> Result<HashMap<i64, Vec<AttributeRow>>, StateError> {
        let mut lists: HashMap<i64, Vec<AttributeRow>> = HashMap::new();
        for (sql, args) in self.reads(reader.engine(), owners) {
            for row in reader.fetch_all(&sql, &args).await? {
                lists.entry(row.i64("owner")?).or_default().push((
                    row.i64("position")?,
                    row.text("key")?,
                    row.text("value")?,
                ));
            }
        }
        Ok(lists)
    }

    // The rows of one owner, in position order.
    pub async fn load_one(
        &self,
        reader: AttributeReader<'_, '_>,
        owner: i64,
    ) -> Result<Vec<AttributeRow>, StateError> {
        Ok(self
            .load(reader, &[owner])
            .await?
            .remove(&owner)
            .unwrap_or_default())
    }

    // Remove every row of `owners`, in bind-safe chunks.
    pub async fn delete_owners(
        &self,
        tx: &mut SqlTx<'_>,
        owners: &[i64],
    ) -> Result<(), StateError> {
        let per = super::sql_runtime::max_rows_for_tx(tx, 1);
        for chunk in owners.chunks(per) {
            let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
            tx.execute(
                &format!(
                    "DELETE FROM {table} WHERE {owner} IN ({ids})",
                    table = self.table,
                    owner = self.owner,
                    ids = binds(chunk.len()),
                ),
                &args,
            )
            .await?;
        }
        Ok(())
    }

    // Write `rows` for `owner`, in bind-safe chunks.
    pub async fn insert(
        &self,
        tx: &mut SqlTx<'_>,
        owner: i64,
        rows: &[(i64, &str, &str)],
    ) -> Result<(), StateError> {
        let per = super::sql_runtime::max_rows_for_tx(tx, 4);
        for chunk in rows.chunks(per) {
            let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
            let args: Vec<SqlArg> = chunk
                .iter()
                .flat_map(|(position, key, value)| {
                    [
                        SqlArg::I64(owner),
                        SqlArg::I64(*position),
                        SqlArg::Text((*key).to_string()),
                        SqlArg::Text((*value).to_string()),
                    ]
                })
                .collect();
            tx.execute(
                &format!(
                    "INSERT INTO {table} ({owner}, position, key, value) VALUES {values}",
                    table = self.table,
                    owner = self.owner,
                ),
                &args,
            )
            .await?;
        }
        Ok(())
    }

    // Remove the rows of `owner` from `position` on.
    pub async fn delete_from(
        &self,
        tx: &mut SqlTx<'_>,
        owner: i64,
        position: i64,
    ) -> Result<(), StateError> {
        tx.execute(
            &format!(
                "DELETE FROM {table} WHERE {owner} = {{}} AND position >= {{}}",
                table = self.table,
                owner = self.owner,
            ),
            &[SqlArg::I64(owner), SqlArg::I64(position)],
        )
        .await?;
        Ok(())
    }

    // Replace the list of `owner`: `before` is what is stored, `after` what
    // it becomes. The rows from the first position that differs are
    // rewritten; nothing before it is touched, and an append deletes
    // nothing.
    pub async fn replace(
        &self,
        tx: &mut SqlTx<'_>,
        owner: i64,
        before: &[(i64, &str, &str)],
        after: &[(i64, &str, &str)],
    ) -> Result<(), StateError> {
        let same = before
            .iter()
            .zip(after)
            .take_while(|(old, new)| old == new)
            .count();
        if same == before.len() && same == after.len() {
            return Ok(());
        }
        if same < before.len() {
            let from = before[same]
                .0
                .min(after.get(same).map_or(i64::MAX, |row| row.0));
            self.delete_from(tx, owner, from).await?;
        }
        self.insert(tx, owner, &after[same..]).await
    }

    // Make `owner`'s stored list `list`: what is stored is read in the
    // transaction, and only the rows from the first that differs written.
    pub async fn set(
        &self,
        tx: &mut SqlTx<'_>,
        owner: i64,
        list: &[(String, String)],
    ) -> Result<(), StateError> {
        let stored = self.load_one(AttributeReader::Tx(&mut *tx), owner).await?;
        let before: Vec<(i64, &str, &str)> = stored
            .iter()
            .map(|(position, key, value)| (*position, key.as_str(), value.as_str()))
            .collect();
        self.replace(tx, owner, &before, &rows_of(list)).await
    }
}

// Rows for a list held in memory: each pair at its index.
pub fn rows_of(list: &[(String, String)]) -> Vec<(i64, &str, &str)> {
    list.iter()
        .enumerate()
        .map(|(position, (key, value))| (position as i64, key.as_str(), value.as_str()))
        .collect()
}

// The list rows make, in position order.
pub fn list_of(rows: Vec<AttributeRow>) -> Vec<(String, String)> {
    rows.into_iter()
        .map(|(_, key, value)| (key, value))
        .collect()
}
