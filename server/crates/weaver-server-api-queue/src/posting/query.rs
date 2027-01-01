// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Object, Result};
use weaver_server_core::Database;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::tags::TagsQueries;

use super::types::{
    PostingJobInputGql, PostingPlanGql, PostingProfileGql, PostingSettingsGql,
    TorrentCreatePlanGql, TorrentJobInputGql, UploadJobField, UploadJobGql, UploadJobPageField,
    UploadJobPageGql, UploadJobStatusGql, UploadKindGql, UploadTorrentGql,
};
use super::{
    built, creator, existing_creator, on, posting_error, request_of, required, torrent_error,
    torrent_request_of,
};
use weaver_server_api_core::auth::{ControlGuard, ReadGuard};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};

/// The upload jobs an `uploadJobs` page holds when `first` is not given.
pub const DEFAULT_UPLOAD_PAGE: usize = 50;
/// The most upload jobs an `uploadJobs` page holds.
pub const MAX_UPLOAD_PAGE: usize = 200;

#[derive(Default)]
pub struct PostingQuery;

#[Object]
impl PostingQuery {
    /// A fresh archive password: 32 letters and digits from the system's
    /// randomness. Nothing is kept.
    #[graphql(guard = "ControlGuard")]
    async fn new_archive_password(&self) -> Result<String> {
        weaver_server_core::posting::new_archive_password().map_err(posting_error)
    }

    /// Whether the creator can offer I2P without exposing proxy settings.
    #[graphql(name = "i2pTorrentAvailable", guard = "ControlGuard")]
    async fn i2p_torrent_available(&self, ctx: &Context<'_>) -> Result<bool> {
        super::i2p_available(ctx, None).await
    }

    /// Upload jobs, newest first, or those of one status, one kind, or
    /// both: the `first`
    /// (50 when not given, at most 200) with an id below `after`, and the
    /// `after` of the next page, null on the last. One job past the page is
    /// read to know whether there is a next; nothing is counted. Jobs left
    /// while posting is off are listed. A selected `progress` or
    /// `postingServers` is read for the whole page at once.
    #[graphql(guard = "ReadGuard")]
    async fn upload_jobs(
        &self,
        ctx: &Context<'_>,
        first: Option<u32>,
        after: Option<u64>,
        status: Option<UploadJobStatusGql>,
        kind: Option<UploadKindGql>,
    ) -> Result<UploadJobPageGql> {
        let Some(service) = built(ctx) else {
            return Ok(UploadJobPageGql {
                items: Vec::new(),
                next_after: None,
            });
        };
        let limit = first.map_or(DEFAULT_UPLOAD_PAGE, |first| first as usize);
        let limit = limit.min(MAX_UPLOAD_PAGE);
        let mut rows = service
            .list(
                kind.map(Into::into),
                status.map(Into::into),
                after,
                limit + 1,
            )
            .await
            .map_err(posting_error)?;
        let next_after = (limit > 0 && rows.len() > limit).then(|| rows[limit - 1].id);
        rows.truncate(limit);
        let mut items: Vec<UploadJobGql> = rows.into_iter().map(Into::into).collect();
        // One load of the posting servers for the whole page, if asked for.
        let servers = super::servers::PostingServers::default();
        for item in &mut items {
            item.page_servers = servers.clone();
            item.in_page = true;
        }
        let asked = UploadJobPageField::Items.within(&ctx.look_ahead());
        if UploadJobField::Progress.asked(&asked) {
            let ids: Vec<u64> = items.iter().map(|item| item.id).collect();
            for (item, live) in items.iter_mut().zip(service.live_of(&ids)) {
                item.live = Some(live);
            }
            if let Some(creator) = creator(ctx) {
                for (item, hashed) in items.iter_mut().zip(creator.hashed_pieces_of(&ids)) {
                    item.page_hashed = Some(hashed);
                }
            }
        }
        let torrent_ids: Vec<u64> = items
            .iter()
            .filter(|item| item.kind == UploadKindGql::Torrent)
            .map(|item| item.id)
            .collect();
        let torrent = UploadJobField::Torrent.within(&asked);
        if UploadJobField::Torrent.asked(&asked) && !torrent_ids.is_empty() {
            // The page's rows by key, and their text only when a field that
            // shows it is selected: one batched read each.
            let texts = super::types::texts_selected(&torrent);
            let store = service.store().clone();
            let (rows, mut texts) = spawn_blocking_with(
                move || {
                    let rows = store.torrents(&torrent_ids)?;
                    let texts = match texts {
                        true => store.torrent_texts(&torrent_ids)?,
                        false => std::collections::HashMap::new(),
                    };
                    Ok((rows, texts))
                },
                state_error,
            )
            .await?;
            let mut rows: std::collections::HashMap<u64, _> =
                rows.into_iter().map(|row| (row.job_id, row)).collect();
            for item in &mut items {
                if item.kind == UploadKindGql::Torrent {
                    item.page_torrent = Some(rows.remove(&item.id).map(|row| {
                        let texts = texts.remove(&item.id).unwrap_or_default();
                        UploadTorrentGql::of(row, texts)
                    }));
                }
            }
        }
        if UploadJobField::Tags.asked(&asked) && !items.is_empty() {
            let db = ctx.data::<Database>()?.clone();
            let ids: Vec<JobId> = items.iter().map(|item| JobId(item.id)).collect();
            let mut tags = spawn_blocking_with(move || db.tags_of_jobs(&ids), state_error).await?;
            for item in &mut items {
                item.page_tags = Some(tags.remove(&item.id).unwrap_or_default());
            }
        }
        Ok(UploadJobPageGql { items, next_after })
    }

    /// One upload job by its id, while posting is on or off; null when
    /// there is none.
    #[graphql(guard = "ReadGuard")]
    async fn upload_job(&self, ctx: &Context<'_>, id: u64) -> Result<Option<UploadJobGql>> {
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

    /// Weaver's own posting values: what a setting no layer sets resolves
    /// to. From and the domain are null: each job derives its own. The lane
    /// count is null: by default every connection is used.
    #[graphql(guard = "ReadGuard")]
    async fn posting_built_in(&self) -> PostingSettingsGql {
        weaver_server_core::posting::store::built_in().into()
    }

    /// What a torrent job would make: its files listed and its pieces laid
    /// out, nothing hashed or saved. Refused as `createTorrentJob` would
    /// refuse it, and with `TORRENTS_DISABLED` while torrents are off.
    #[graphql(guard = "ControlGuard")]
    async fn torrent_create_plan(
        &self,
        ctx: &Context<'_>,
        input: TorrentJobInputGql,
    ) -> Result<TorrentCreatePlanGql> {
        let creator = existing_creator(ctx)?;
        let request = torrent_request_of(ctx, input).await?;
        Ok(creator.plan(request).await.map_err(torrent_error)?.into())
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
