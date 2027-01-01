// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Object, Result};
use weaver_server_core::posting::PostingService;
use weaver_server_core::posting::{PostingRefusalCode, store::PostingCode};

use graphql_turbo::Upload;
use weaver_server_core::MAX_TORRENT_FILE_BYTES;

use super::types::{
    PostingJobInputGql, PostingProfileGql, PostingSettingsGql, PostingSettingsInput,
    TorrentJobInputGql, TrackerTorrentResultGql, UploadJobGql,
};
use super::{
    existing, existing_creator, is_torrent_job, may_seed_source, posting_error, request_of,
    required, torrent_error, torrent_request_of,
};
use weaver_server_api_core::auth::{AdminGuard, ControlGuard, graphql_error};
use weaver_server_api_core::refusal_code::RefusalCode;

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
                RefusalCode::Posting(PostingRefusalCode::Job(PostingCode::JobNotFound)),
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
        if is_torrent_job(service, id).await? {
            let creator = existing_creator(ctx)?;
            creator.pause(id).await.map_err(torrent_error)?;
        } else {
            service.pause(id).await.map_err(posting_error)?;
        }
        changed(service, id).await
    }

    /// Resume a paused or held upload job: it goes back to the queue.
    /// Refused with `POSTING_DISABLED` for a usenet job while posting is
    /// off, and with `TORRENTS_DISABLED` for a torrent job while torrents
    /// are off.
    #[graphql(guard = "ControlGuard")]
    async fn resume_upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<UploadJobGql> {
        let service = existing(ctx)?;
        if is_torrent_job(service, id).await? {
            let creator = existing_creator(ctx)?;
            creator.resume(id).await.map_err(torrent_error)?;
        } else {
            let service = required(ctx)?;
            service.resume(id).await.map_err(posting_error)?;
        }
        changed(service, id).await
    }

    /// Cancel an upload job: a run under way stops and its staging is
    /// deleted. Taken while posting is off too.
    #[graphql(guard = "ControlGuard")]
    async fn cancel_upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<UploadJobGql> {
        let service = existing(ctx)?;
        if is_torrent_job(service, id).await? {
            let creator = existing_creator(ctx)?;
            creator.cancel(id).await.map_err(torrent_error)?;
        } else {
            service.cancel(id).await.map_err(posting_error)?;
        }
        changed(service, id).await
    }

    /// Remove an upload job that is settled, paused, queued or held: its
    /// row, state, tags and NZB or .torrent file. A torrent that seeds a
    /// made .torrent stays. The job as it was. Taken while posting or
    /// torrents are off too.
    #[graphql(guard = "ControlGuard")]
    async fn remove_upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<UploadJobGql> {
        let service = existing(ctx)?;
        if is_torrent_job(service, id).await? {
            let creator = existing_creator(ctx)?;
            return Ok(creator.remove(id).await.map_err(torrent_error)?.into());
        }
        Ok(service.remove(id).await.map_err(posting_error)?.into())
    }

    /// Make a torrent job: a .torrent made of one file or folder, seeded
    /// in place once made unless `startSeeding` is false. Queued behind the
    /// torrent jobs before it; one is made at a time. Refused with
    /// `TORRENTS_DISABLED` while torrents are off.
    #[graphql(guard = "ControlGuard")]
    async fn create_torrent_job(
        &self,
        ctx: &Context<'_>,
        input: TorrentJobInputGql,
    ) -> Result<UploadJobGql> {
        let creator = existing_creator(ctx)?;
        let request = torrent_request_of(ctx, input).await?;
        Ok(creator.create(request).await.map_err(torrent_error)?.into())
    }

    /// Add the tracker's copy of a created torrent job's .torrent. The same
    /// data seeds in its place (`REPLACED`), the same info hash adds its
    /// trackers to the torrent that seeds it (`ALREADY_SEEDING`). A copy that
    /// does not describe the same data is refused with
    /// `TORRENT_COPY_DIFFERENT`, and nothing is added or changed. Refused
    /// with `TORRENTS_DISABLED` while torrents are off, and with `FORBIDDEN`
    /// when the job's source is outside the folders the key may place
    /// downloads in.
    #[graphql(guard = "ControlGuard")]
    async fn add_tracker_torrent(
        &self,
        ctx: &Context<'_>,
        id: u64,
        torrent: Upload,
    ) -> Result<TrackerTorrentResultGql> {
        let creator = existing_creator(ctx)?;
        let source = creator.source_path(id).await.map_err(torrent_error)?;
        may_seed_source(ctx, source).await?;
        let upload = torrent.value(ctx)?;
        let bytes = tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut bytes = Vec::new();
            std::io::Cursor::new(upload.content)
                .take(MAX_TORRENT_FILE_BYTES as u64 + 1)
                .read_to_end(&mut bytes)
                .map(|_| bytes)
        })
        .await
        .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?
        .map_err(|error| {
            graphql_error(
                RefusalCode::Internal,
                format!("the upload could not be read: {error}"),
            )
        })?;
        Ok(creator
            .add_tracker_copy(id, bytes)
            .await
            .map_err(torrent_error)?
            .into())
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
