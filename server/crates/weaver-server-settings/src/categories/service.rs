// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::categories::CategoryConfig;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::SqlRuntime;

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
                        tx.execute("DELETE FROM categories", &[]).await?;
                        for category in categories {
                            let args =
                                crate::categories::record::CategoryRecord::from_config(&category)
                                    .into_args()?;
                            tx.execute(
                                &format!(
                                    "INSERT INTO categories ({}) VALUES ({{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}})",
                                    crate::categories::record::CATEGORY_COLUMNS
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
