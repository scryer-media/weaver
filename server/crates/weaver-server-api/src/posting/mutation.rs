// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{Context, Object, Result};
use weaver_server_core::posting::PostingService;

use super::types::{
    PostingJobInputGql, PostingProfileGql, PostingSettingsGql, PostingSettingsInput, UploadJobGql,
};
use super::{existing, posting_error, request_of, required};
use crate::auth::{AdminGuard, ControlGuard, graphql_error};

#[derive(Default)]
pub struct PostingMutation;

// Job `id` as it stands after a change.
async fn changed(service: &PostingService, id: u64) -> Result<UploadJobGql> {
    service
        .job(id)
        .await
        .map_err(posting_error)?
        .map(Into::into)
        .ok_or_else(|| {
            graphql_error(
                weaver_server_core::jobs::model::POSTING_JOB_NOT_FOUND,
                format!("upload job {id} left before it was read"),
            )
        })
}

#[Object]
impl PostingMutation {
    /// Make a usenet upload job: its settings resolved over its overrides,
    /// its profile, the saved defaults and the built-in values, and frozen
    /// into it. Queued behind the jobs before it.
    #[graphql(guard = "ControlGuard")]
    async fn create_posting_job(
        &self,
        ctx: &Context<'_>,
        input: PostingJobInputGql,
    ) -> Result<UploadJobGql> {
        let service = required(ctx)?;
        let request = request_of(ctx, input).await?;
        Ok(service.create(request).await.map_err(posting_error)?.into())
    }

    /// Pause an upload job: a run under way stops after the article in
    /// flight, its staging kept. Taken while posting is off too.
    #[graphql(guard = "ControlGuard")]
    async fn pause_upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<UploadJobGql> {
        let service = existing(ctx)?;
        service.pause(id).await.map_err(posting_error)?;
        changed(service, id).await
    }

    /// Resume a paused or held upload job: it goes back to the queue.
    #[graphql(guard = "ControlGuard")]
    async fn resume_upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<UploadJobGql> {
        let service = required(ctx)?;
        service.resume(id).await.map_err(posting_error)?;
        changed(service, id).await
    }

    /// Cancel an upload job: a run under way stops and its staging is
    /// deleted. Taken while posting is off too.
    #[graphql(guard = "ControlGuard")]
    async fn cancel_upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<UploadJobGql> {
        let service = existing(ctx)?;
        service.cancel(id).await.map_err(posting_error)?;
        changed(service, id).await
    }

    /// Remove an upload job that is settled, paused, queued or held: its
    /// row, state, tags and NZB file. The job as it was. Taken while
    /// posting is off too.
    #[graphql(guard = "ControlGuard")]
    async fn remove_upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<UploadJobGql> {
        let service = existing(ctx)?;
        Ok(service.remove(id).await.map_err(posting_error)?.into())
    }

    /// Save the posting defaults, replacing those saved before. Jobs
    /// already made keep their frozen settings.
    #[graphql(guard = "AdminGuard")]
    async fn save_posting_defaults(
        &self,
        ctx: &Context<'_>,
        settings: PostingSettingsInput,
    ) -> Result<PostingSettingsGql> {
        let service = required(ctx)?;
        service
            .save_defaults(settings.into())
            .await
            .map_err(posting_error)?;
        Ok(service.defaults().await.map_err(posting_error)?.into())
    }

    /// Save a posting profile under `name`, replacing one of that name.
    /// `servers` are the ids of the servers its jobs post to, in the order
    /// they take them; empty, null or left out, for every server that may post.
    /// An id listed twice, or one with no server, is refused with
    /// `POSTING_SERVERS_INVALID`.
    #[graphql(guard = "AdminGuard")]
    async fn save_posting_profile(
        &self,
        ctx: &Context<'_>,
        name: String,
        settings: PostingSettingsInput,
        servers: Option<Vec<u32>>,
    ) -> Result<PostingProfileGql> {
        let service = required(ctx)?;
        Ok(service
            .save_profile(name, settings.into(), servers.unwrap_or_default())
            .await
            .map_err(posting_error)?
            .into())
    }

    /// Delete the posting profile `name`: whether there was one. Jobs made
    /// from it keep their frozen settings.
    #[graphql(guard = "AdminGuard")]
    async fn delete_posting_profile(&self, ctx: &Context<'_>, name: String) -> Result<bool> {
        let service = required(ctx)?;
        service.delete_profile(name).await.map_err(posting_error)
    }
}
