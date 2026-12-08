// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{Context, Object, Result};
use weaver_server_core::Database;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::tags::TagsQueries;

use super::types::{
    PostingJobGql, PostingJobInputGql, PostingJobPageGql, PostingJobStatusGql, PostingPlanGql,
    PostingProfileGql, PostingSettingsGql,
};
use super::{built, on, posting_error, request_of, required};
use crate::auth::{ControlGuard, ReadGuard};
use crate::observability::{spawn_blocking_with, state_error};

/// The posting jobs a `postingJobs` page holds when `first` is not given.
pub const DEFAULT_POSTING_PAGE: usize = 50;
/// The most posting jobs a `postingJobs` page holds.
pub const MAX_POSTING_PAGE: usize = 200;

#[derive(Default)]
pub struct PostingQuery;

#[Object]
impl PostingQuery {
    /// Posting jobs, newest first, or those of one status: the `first`
    /// (50 when not given, at most 200) with an id below `after`, and the
    /// `after` of the next page, null on the last. One job past the page is
    /// read to know whether there is a next; nothing is counted. Jobs left
    /// while posting is off are listed. A selected `progress` is read for
    /// the whole page at once.
    #[graphql(guard = "ReadGuard")]
    async fn posting_jobs(
        &self,
        ctx: &Context<'_>,
        first: Option<u32>,
        after: Option<u64>,
        status: Option<PostingJobStatusGql>,
    ) -> Result<PostingJobPageGql> {
        let Some(service) = built(ctx) else {
            return Ok(PostingJobPageGql {
                items: Vec::new(),
                next_after: None,
            });
        };
        let limit = first.map_or(DEFAULT_POSTING_PAGE, |first| first as usize);
        let limit = limit.min(MAX_POSTING_PAGE);
        let mut rows = service
            .list(status.map(Into::into), after, limit + 1)
            .await
            .map_err(posting_error)?;
        let next_after = (limit > 0 && rows.len() > limit).then(|| rows[limit - 1].id);
        rows.truncate(limit);
        let mut items: Vec<PostingJobGql> = rows.into_iter().map(Into::into).collect();
        if ctx.look_ahead().field("items").field("progress").exists() {
            let ids: Vec<u64> = items.iter().map(|item| item.id).collect();
            for (item, live) in items.iter_mut().zip(service.live_of(&ids)) {
                item.live = Some(live);
            }
        }
        if ctx.look_ahead().field("items").field("tags").exists() && !items.is_empty() {
            let db = ctx.data::<Database>()?.clone();
            let ids: Vec<JobId> = items.iter().map(|item| JobId(item.id)).collect();
            let mut tags = spawn_blocking_with(move || db.tags_of_jobs(&ids), state_error).await?;
            for item in &mut items {
                item.page_tags = Some(tags.remove(&item.id).unwrap_or_default());
            }
        }
        Ok(PostingJobPageGql { items, next_after })
    }

    /// One posting job by its id, while posting is on or off; null when
    /// there is none.
    #[graphql(guard = "ReadGuard")]
    async fn posting_job(&self, ctx: &Context<'_>, id: u64) -> Result<Option<PostingJobGql>> {
        let Some(service) = built(ctx) else {
            return Ok(None);
        };
        Ok(service
            .job(id)
            .await
            .map_err(posting_error)?
            .map(Into::into))
    }

    /// The saved posting profiles, by name; empty while posting is off.
    #[graphql(guard = "ReadGuard")]
    async fn posting_profiles(&self, ctx: &Context<'_>) -> Result<Vec<PostingProfileGql>> {
        let Some(service) = on(ctx) else {
            return Ok(Vec::new());
        };
        Ok(service
            .profiles()
            .await
            .map_err(posting_error)?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// The saved posting defaults; null while posting is off.
    #[graphql(guard = "ReadGuard")]
    async fn posting_defaults(&self, ctx: &Context<'_>) -> Result<Option<PostingSettingsGql>> {
        let Some(service) = on(ctx) else {
            return Ok(None);
        };
        Ok(Some(
            service.defaults().await.map_err(posting_error)?.into(),
        ))
    }

    /// What a posting job would be: its inputs walked and its settings
    /// resolved, with the layer each came from. Nothing is saved. Refused
    /// with `POSTING_DISABLED` while posting is off.
    #[graphql(guard = "ControlGuard")]
    async fn posting_plan(
        &self,
        ctx: &Context<'_>,
        input: PostingJobInputGql,
    ) -> Result<Option<PostingPlanGql>> {
        let service = required(ctx)?;
        let request = request_of(ctx, input).await?;
        Ok(Some(
            service.plan(request).await.map_err(posting_error)?.into(),
        ))
    }
}
