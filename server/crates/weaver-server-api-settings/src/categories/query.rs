// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::ControlGuard;
use weaver_server_api_core::observability::with_timed_config_read;
use weaver_server_api_types::categories::types::Category;
use weaver_server_core::settings::SharedConfig;

#[derive(Default)]
pub struct CategoriesQuery;

#[Object]
impl CategoriesQuery {
    /// List all configured categories.
    #[graphql(guard = "ControlGuard")]
    async fn categories(&self, ctx: &Context<'_>) -> Result<Vec<Category>> {
        let config = ctx.data::<SharedConfig>()?;
        Ok(
            with_timed_config_read(config, "categories.query.categories", |cfg| {
                cfg.categories.iter().map(Category::from).collect()
            })
            .await,
        )
    }
}
