// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::categories::CategoryConfig;
use crate::categories::record::{CATEGORY_COLUMNS, CategoryRecord};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, max_rows_for_tx};
use weaver_server_net::proxies::{Consumer, TorrentScope};

pub trait CategoriesPersistenceQueries {
    fn insert_category(&self, category: &CategoryConfig) -> Result<(), StateError>;
    fn update_category(&self, category: &CategoryConfig) -> Result<(), StateError>;
    fn delete_category(&self, id: u32) -> Result<bool, StateError>;
    fn delete_categories(&self, ids: &[u32]) -> Result<u64, StateError>;
}

impl CategoriesPersistenceQueries for Database {
    fn insert_category(&self, category: &CategoryConfig) -> Result<(), StateError> {
        let datastore = self.datastore();
        let args = CategoryRecord::from_config(category).into_args()?;
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                &format!(
                    "INSERT INTO categories ({CATEGORY_COLUMNS}) VALUES ({{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}})"
                ),
                &args,
            )
            .await?;
            Ok(())
        })
    }

    fn update_category(&self, category: &CategoryConfig) -> Result<(), StateError> {
        let datastore = self.datastore();
        // The id binds first in `into_args`, last here.
        let mut args = CategoryRecord::from_config(category).into_args()?;
        args.rotate_left(1);
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE categories
                    SET name = {}, dest_dir = {}, aliases = {}, seeding = {}, torrent_route = {}, unpack = {}, upload_cap = {}, content_layout = {}, incomplete_dir = {}, incomplete_off = {}, share_id = {}, share_folder = {}
                  WHERE id = {}",
                &args,
            )
            .await?;
            Ok(())
        })
    }

    // Returns whether the category existed. Its torrent route goes with it,
    // so a category given its id later starts on the default route.
    fn delete_category(&self, id: u32) -> Result<bool, StateError> {
        self.delete_categories(&[id]).map(|deleted| deleted > 0)
    }

    // Returns how many of `ids` existed. Each one's torrent route goes with
    // it, so a category given its id later starts on the default route. One
    // transaction, the ids bound in chunks.
    fn delete_categories(&self, ids: &[u32]) -> Result<u64, StateError> {
        if ids.is_empty() {
            return Ok(0);
        }
        let datastore = self.datastore();
        let ids = ids.to_vec();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DeleteCategories, |tx| {
                let ids = ids.clone();
                Box::pin(async move {
                    let mut changed = 0;
                    for chunk in ids.chunks(max_rows_for_tx(tx, 1)) {
                        let marks = vec!["{}"; chunk.len()].join(", ");
                        let args: Vec<SqlArg> =
                            chunk.iter().map(|&id| SqlArg::I64(i64::from(id))).collect();
                        changed += tx
                            .execute(
                                &format!("DELETE FROM categories WHERE id IN ({marks})"),
                                &args,
                            )
                            .await?;
                        let args: Vec<SqlArg> = chunk
                            .iter()
                            .map(|&id| {
                                SqlArg::Text(Consumer::Torrent(TorrentScope::Category(id)).key())
                            })
                            .collect();
                        tx.execute(
                            &format!("DELETE FROM proxy_routes WHERE consumer IN ({marks})"),
                            &args,
                        )
                        .await?;
                    }
                    Ok(changed)
                })
            })
            .await
        })
    }
}
