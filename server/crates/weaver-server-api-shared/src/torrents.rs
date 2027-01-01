// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Result};
use weaver_server_core::torrents::service::{TorrentService, TorrentSettings};

use weaver_server_api_core::auth::graphql_error;
use weaver_server_api_core::refusal_code::RefusalCode;

pub use weaver_server_api_types::resolve::torrents::service;

// What of a build is left out, worded as it stands.
pub fn left_out(refused: impl std::error::Error) -> graphql_turbo::Error {
    graphql_error(RefusalCode::NotInBuild, refused.to_string())
}

// Why nothing of cross-seeding, or of the search for them, is done: each cause
// by its own code.
pub fn not_on(refused: impl std::error::Error + Copy + Into<RefusalCode>) -> graphql_turbo::Error {
    graphql_error(refused.into(), refused.to_string())
}

// After a tracker rule changes: the torrent client matches every torrent's
// trackers against the rules as they are now.
pub async fn reload_tracker_rules(ctx: &Context<'_>) -> Result<()> {
    if let Some(torrents) = ctx.data_opt::<TorrentService>() {
        torrents.reload_tracker_rules().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
    }
    Ok(())
}

// After a settings or category change: the torrent client takes the
// settings as they are now.
pub async fn reconcile(ctx: &Context<'_>) -> Result<()> {
    if let Some(torrents) = ctx.data_opt::<TorrentService>() {
        let config = ctx.data::<weaver_server_core::settings::SharedConfig>()?;
        torrents
            .set_settings(TorrentSettings::of(&*config.read().await))
            .await;
    }
    Ok(())
}
