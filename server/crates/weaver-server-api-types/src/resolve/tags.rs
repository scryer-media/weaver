// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Result};
use std::sync::Arc;
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_core::Database;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::tags::{TagSnapshot, TagsQueries};

// The tags as stored: from memory when nothing changed them since the last
// read, else read off the async workers.
pub async fn tag_snapshot(db: &Database) -> Result<Arc<TagSnapshot>> {
    if let Some(snapshot) = db.cached_tag_snapshot() {
        return Ok(snapshot);
    }
    let db = db.clone();
    spawn_blocking_with(move || db.tag_snapshot(), state_error).await
}

// A job's tags, for a `tags` field.
pub async fn tags_of(ctx: &Context<'_>, job_id: u64) -> Result<Vec<String>> {
    let snapshot = tag_snapshot(ctx.data::<Database>()?).await?;
    Ok(snapshot.of(JobId(job_id)).to_vec())
}
