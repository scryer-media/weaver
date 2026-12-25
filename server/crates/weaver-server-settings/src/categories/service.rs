// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashSet;

use crate::categories::CategoryConfig;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, max_rows_for_tx};

// What a name set aside begins with: no category is called so.
const NAME_SET_ASIDE: char = '\u{1}';

pub trait CategoriesServiceInternalQueries {
    fn replace_categories(&self, categories: &[CategoryConfig]) -> Result<(), StateError>;
}

impl CategoriesServiceInternalQueries for Database {
    fn replace_categories(&self, categories: &[CategoryConfig]) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking({
            let categories = categories.to_vec();
            async move {
                SqlRuntime::run_in_transaction(&datastore, WriteLabel::ReplaceCategories, |tx| {
                    let categories = categories.clone();
                    Box::pin(async move {
                        let kept: HashSet<_> =
                            categories.iter().map(|category| i64::from(category.id)).collect();
                        let mut dropped = Vec::new();
                        for row in tx.fetch_all("SELECT id FROM categories", &[]).await? {
                            let id = row.i64("id")?;
                            if !kept.contains(&id) {
                                dropped.push(SqlArg::I64(id));
                            }
                        }
                        for chunk in dropped.chunks(max_rows_for_tx(tx, 1)) {
                            let marks = vec!["{}"; chunk.len()].join(", ");
                            tx.execute(
                                &format!("DELETE FROM categories WHERE id IN ({marks})"),
                                chunk,
                            )
                            .await?;
                        }
                        // One kept stays the row it is, and what refers to it
                        // with it. Its name is set aside first: two may take
                        // each other's.
                        tx.execute(
                            "UPDATE categories SET name = {} || CAST(id AS TEXT)",
                            &[SqlArg::Text(NAME_SET_ASIDE.to_string())],
                        )
                        .await?;
                        for category in categories {
                            let args =
                                crate::categories::record::CategoryRecord::from_config(&category)
                                    .into_args()?;
                            tx.execute(
                                &format!(
                                    "INSERT INTO categories ({}) VALUES ({{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}})
                                     ON CONFLICT (id) DO UPDATE SET {}",
                                    crate::categories::record::CATEGORY_COLUMNS,
                                    crate::categories::record::CATEGORY_COLUMNS
                                        .split(", ")
                                        .map(str::trim)
                                        .filter(|column| *column != "id")
                                        .map(|column| format!("{column} = excluded.{column}"))
                                        .collect::<Vec<_>>()
                                        .join(", ")
                                ),
                                &args,
                            )
                            .await?;
                        }
                        // A category this drops takes its torrent route.
                        tx.execute(
                            "DELETE FROM proxy_routes
                              WHERE consumer LIKE 'torrent:category:%'
                                AND NOT EXISTS (
                                    SELECT 1 FROM categories
                                     WHERE 'torrent:category:' || CAST(categories.id AS TEXT)
                                         = proxy_routes.consumer
                                )",
                            &[],
                        )
                        .await?;
                        Ok(())
                    })
                })
                .await
            }
        })
    }
}
