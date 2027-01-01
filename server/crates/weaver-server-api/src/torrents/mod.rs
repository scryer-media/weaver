// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod cross_seed;
pub(crate) mod cross_seed_controls;
pub(crate) mod mutation;
pub(crate) mod query;
pub(crate) mod search_sources;
pub(crate) mod subscription;
pub mod types;

pub use cross_seed_controls::{CrossSeedControlsMutation, CrossSeedControlsQuery};
pub use mutation::TorrentsMutation;
pub use query::TorrentsQuery;
pub use search_sources::{CrossSeedSearchSourcesMutation, CrossSeedSearchSourcesQuery};
pub use subscription::TorrentsSubscription;

use graphql_turbo::{Context, Result};
use weaver_server_core::torrents::service::{ListError, NotReady};

use crate::auth::{graphql_error, not_found};
use crate::refusal_code::RefusalCode;
use crate::shared::torrents::service;
use types::TorrentGql;
use weaver_server_api_types::resolve::torrents::{
    read_torrent, refuse_detail_only, refuse_off_row, shown_of,
};

pub use weaver_server_api_types::resolve::torrents::{MagnetShare, QueueTorrentRows};
pub(crate) use weaver_server_api_types::resolve::torrents::{
    SharedTorrentField, TorrentField, on_detail_only,
};

// The torrent `id` a mutation changed, as `field` selects it.
async fn changed_torrent(ctx: &Context<'_>, id: u64) -> Result<TorrentGql> {
    read_torrent(ctx, &ctx.look_ahead(), id)
        .await?
        .ok_or_else(|| not_found(format!("torrent {id} left before it was read")))
}

// An answer that needs every torrent, asked for while the stored torrents
// are still being read at start: said under its own code, so a client asks
// again rather than showing some of them as all.
fn not_ready(why: NotReady) -> graphql_turbo::Error {
    graphql_error(RefusalCode::TorrentsLoading, why.to_string())
}

fn list_error(error: ListError) -> graphql_turbo::Error {
    match error {
        ListError::NotReady(why) => not_ready(why),
        ListError::State(error) => crate::observability::state_error(error),
    }
}
