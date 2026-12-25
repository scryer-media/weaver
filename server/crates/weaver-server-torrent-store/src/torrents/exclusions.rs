// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the operator left out of cross-seeding: categories and tags. A torrent
// in such a category or with such a tag, and a finished Usenet job in such a
// category, is no source of a cross-seed and is not searched for.

use std::collections::BTreeSet;

use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx, max_rows_for_tx};
use weaver_server_db::persistence::{StateError, TorrentColumn, WriteLabel};

use super::queries::{TorrentDatabase, corrupt};

/// The most categories, and the most tags, that may be left out.
pub const MAX_EXCLUDED: usize = 1_000;

// That the torrent a query calls `$torrent` is not left out: a step of a
// primary key for its category, and one for each of its tags.
macro_rules! torrent_not_excluded {
    ($torrent:literal) => {
        concat!(
            " AND NOT EXISTS (SELECT 1 FROM cross_seed_excluded_categories x \
                               WHERE x.category_id = ",
            $torrent,
            ".category_id) \
              AND NOT EXISTS (SELECT 1 FROM job_tags g \
                                JOIN cross_seed_excluded_tags e ON e.tag = g.tag \
                               WHERE g.job_id = ",
            $torrent,
            ".job_id)"
        )
    };
}

// That the finished Usenet job a query calls `$job` is not left out. The
// history has its category by name: the names left out are read once for a
// query.
macro_rules! usenet_not_excluded {
    ($job:literal) => {
        concat!(
            " AND NOT EXISTS (SELECT 1 FROM job_history q WHERE q.job_id = ",
            $job,
            ".job_id AND LOWER(q.category) IN \
                 (SELECT LOWER(c.name) FROM cross_seed_excluded_categories x \
                    CROSS JOIN categories c WHERE c.id = x.category_id))"
        )
    };
}

pub(super) use {torrent_not_excluded, usenet_not_excluded};

/// What is left out: the ids of categories and the names of tags, in order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Exclusions {
    pub categories: BTreeSet<u32>,
    pub tags: BTreeSet<String>,
}

/// Why what is to be left out was not kept. Nothing was changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ExclusionFault {
    #[error("at most {MAX_EXCLUDED} categories and {MAX_EXCLUDED} tags can be left out")]
    TooMany,
    #[error("there is no such category")]
    UnknownCategory,
    #[error("there is no such tag")]
    UnknownTag,
}

pub trait CrossSeedExclusions {
    fn cross_seed_exclusions(&self) -> Result<Exclusions, StateError>;
    /// Leaves out these and no others.
    fn set_cross_seed_exclusions(
        &self,
        exclusions: Exclusions,
    ) -> Result<Result<(), ExclusionFault>, StateError>;
}

// A table of what is left out, and the one it is of.
struct Listed {
    table: &'static str,
    column: &'static str,
    of: &'static str,
    key: &'static str,
}

const CATEGORIES: Listed = Listed {
    table: "cross_seed_excluded_categories",
    column: "category_id",
    of: "categories",
    key: "id",
};
const TAGS: Listed = Listed {
    table: "cross_seed_excluded_tags",
    column: "tag",
    of: "tags",
    key: "name",
};

impl Listed {
    // Whether there is a row for each of `keys`, no two of them the same.
    async fn all_there(&self, tx: &mut SqlTx<'_>, keys: &[SqlArg]) -> Result<bool, StateError> {
        let Self { of, key, .. } = self;
        let mut there = 0;
        for chunk in keys.chunks(max_rows_for_tx(tx, 1)) {
            let marks = vec!["{}"; chunk.len()].join(", ");
            let sql = format!("SELECT {key} FROM {of} WHERE {key} IN ({marks})");
            there += tx.fetch_all(&sql, chunk).await?.len();
        }
        Ok(there == keys.len())
    }

    async fn replace(&self, tx: &mut SqlTx<'_>, keys: &[SqlArg]) -> Result<(), StateError> {
        let Self { table, column, .. } = self;
        tx.execute(&format!("DELETE FROM {table}"), &[]).await?;
        for chunk in keys.chunks(max_rows_for_tx(tx, 1)) {
            let values = vec!["({})"; chunk.len()].join(", ");
            let sql = format!("INSERT INTO {table} ({column}) VALUES {values}");
            tx.execute(&sql, chunk).await?;
        }
        Ok(())
    }
}

impl<T: TorrentDatabase> CrossSeedExclusions for T {
    fn cross_seed_exclusions(&self) -> Result<Exclusions, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let categories = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT category_id FROM cross_seed_excluded_categories",
                &[],
            )
            .await?;
            let tags = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT tag FROM cross_seed_excluded_tags",
                &[],
            )
            .await?;
            Ok(Exclusions {
                categories: categories
                    .iter()
                    .map(|row| {
                        let id = row.i64("category_id")?;
                        u32::try_from(id).map_err(|_| corrupt(TorrentColumn::CategoryId, id))
                    })
                    .collect::<Result<_, StateError>>()?,
                tags: tags
                    .iter()
                    .map(|row| row.text("tag"))
                    .collect::<Result<_, _>>()?,
            })
        })
    }

    fn set_cross_seed_exclusions(
        &self,
        exclusions: Exclusions,
    ) -> Result<Result<(), ExclusionFault>, StateError> {
        let Exclusions { categories, tags } = exclusions;
        if categories.len().max(tags.len()) > MAX_EXCLUDED {
            return Ok(Err(ExclusionFault::TooMany));
        }
        let categories: Vec<_> = categories
            .into_iter()
            .map(|id| SqlArg::I64(i64::from(id)))
            .collect();
        let tags: Vec<_> = tags.into_iter().map(SqlArg::Text).collect();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::SetCrossSeedExclusions, |tx| {
                let (categories, tags) = (categories.clone(), tags.clone());
                Box::pin(async move {
                    if !CATEGORIES.all_there(tx, &categories).await? {
                        return Ok(Err(ExclusionFault::UnknownCategory));
                    }
                    if !TAGS.all_there(tx, &tags).await? {
                        return Ok(Err(ExclusionFault::UnknownTag));
                    }
                    CATEGORIES.replace(tx, &categories).await?;
                    TAGS.replace(tx, &tags).await?;
                    Ok(Ok(()))
                })
            })
            .await
        })
    }
}
