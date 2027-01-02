// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Result};
use weaver_server_core::{Database, proxies as core};

// Saves the global limits `change` makes of the stored ones, and puts them in
// force.
pub async fn save_bandwidth(
    ctx: &Context<'_>,
    change: impl FnOnce(core::Bandwidth) -> core::Bandwidth,
) -> Result<core::Bandwidth> {
    let handle = ctx.data::<weaver_server_core::SchedulerHandle>()?;
    let config = ctx.data::<weaver_server_core::settings::SharedConfig>()?;
    let db = ctx.data::<Database>()?;
    let _guard = weaver_server_core::settings::service::SETTINGS_MUTATION_GUARD
        .lock()
        .await;
    let bandwidth = change(config.read().await.bandwidth);
    handle
        .save_bandwidth(db, config, bandwidth)
        .await
        .map_err(|error| match error {
            weaver_server_core::SchedulerError::State(error) => {
                weaver_server_api_core::observability::state_error(error)
            }
            error => weaver_server_api_core::observability::scheduler_error(error),
        })?;
    Ok(bandwidth)
}
