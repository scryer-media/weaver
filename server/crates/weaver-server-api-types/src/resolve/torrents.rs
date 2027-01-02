// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::types::CLIENT_REQUEST_ID_ATTRIBUTE_KEY;
use crate::torrents::types::{SubmitTorrentResultGql, SubmitTorrentStatusGql, TorrentGql};
use graphql_turbo::{Context, Lookahead, Result};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use weaver_server_api_core::auth::{graphql_error, invalid_input, not_found};
use weaver_server_api_core::observability::state_error;
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_core::Protocol;
use weaver_server_core::jobs::class::AddRefusal;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::torrents::model::CrossSeedSourceKind;
use weaver_server_core::torrents::rename::RenameCode;
use weaver_server_core::torrents::service::listing::Shown;
use weaver_server_core::torrents::service::snapshot::TorrentRow;
use weaver_server_core::torrents::service::{ActionError, AddError, AddRequest, TorrentService};

// The torrent client. It starts with the server; the settings turn it on
// and off while it runs.
pub fn service<'a>(ctx: &'a Context<'_>) -> Result<&'a TorrentService> {
    ctx.data_opt::<TorrentService>().ok_or_else(|| {
        graphql_error(
            RefusalCode::Disabled(Protocol::Torrent.names().disabled_code),
            "the torrent client is not running",
        )
    })
}

// What a torrent selection is read for.
weaver_server_api_core::selected_field::selected_fields! {
    TorrentField of "Torrent" {
        Trackers => "trackers",
        Tags => "tags",
        Files => "files",
        PeerConnections => "peerConnections",
        CrossSeeds => "crossSeeds",
        Unpacking => "unpacking",
        SavePath => "savePath",
    }
}

// What a list of torrents reads in one load for them all.
weaver_server_api_core::selected_field::selected_fields! {
    SharedTorrentField of "Torrent" {
        MagnetLink => "magnetLink",
        WebSeeds => "webSeeds",
        CrossSeedOf => "crossSeedOf",
        CrossSeedUsenetJobId => "crossSeedUsenetJobId",
    }
}

// What a torrent's unpacking is read for.
weaver_server_api_core::selected_field::selected_fields! {
    TorrentUnpackingField of "TorrentUnpacking" {
        Files => "files",
    }
}

// What one torrent's selection `field` shows beside its own fields. Its
// files are paged by their own read, so the view is read without them.
pub fn shown_of(field: &Lookahead<'_>) -> Shown {
    Shown {
        files: false,
        trackers: TorrentField::Trackers.asked(field),
        tags: TorrentField::Tags.asked(field),
        attributes: false,
    }
}

// The torrent `id`, reading only what `field`, its selection, shows.
pub async fn read_torrent(
    ctx: &Context<'_>,
    field: &Lookahead<'_>,
    id: u64,
) -> Result<Option<TorrentGql>> {
    Ok(service(ctx)?
        .torrent_read(JobId(id), shown_of(field))
        .await
        .map(|(view, one_file)| TorrentGql::of(view, one_file)))
}

/// The published torrent rows a list of queue items shares: read once for
/// the whole list, and only when one of its items' `torrent` is asked for.
#[derive(Clone, Default)]
pub struct QueueTorrentRows(Option<Arc<SharedRows>>);

struct SharedRows {
    ids: Vec<JobId>,
    rows: OnceLock<HashMap<JobId, Arc<TorrentRow>>>,
    magnets: MagnetShare,
}

/// The magnet links, web seeds and cross-seed sources a list of torrents
/// shares: each read in one load for every torrent of the list, and only
/// when one of them asks for its `magnetLink`, its `webSeeds`, its
/// `crossSeedOf` or its `crossSeedUsenetJobId`. A torrent read alone has
/// none, and loads its own.
#[derive(Clone, Default)]
pub struct MagnetShare(Option<Arc<SharedMagnets>>);

struct SharedMagnets {
    ids: Vec<JobId>,
    links: tokio::sync::OnceCell<HashMap<JobId, String>>,
    web_seeds: tokio::sync::OnceCell<HashMap<JobId, Vec<String>>>,
    sources: tokio::sync::OnceCell<HashMap<JobId, (CrossSeedSourceKind, JobId)>>,
}

impl std::fmt::Debug for MagnetShare {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MagnetShare")
    }
}

impl MagnetShare {
    /// One share of the links of `ids`.
    pub fn of(ids: Vec<JobId>) -> Self {
        Self(Some(Arc::new(SharedMagnets {
            ids,
            links: tokio::sync::OnceCell::new(),
            web_seeds: tokio::sync::OnceCell::new(),
            sources: tokio::sync::OnceCell::new(),
        })))
    }

    /// `items`, each holding one share of the links of them all, when
    /// `field`, the selection of one of them, asks for what is shared.
    pub fn share(items: &mut [TorrentGql], field: &Lookahead<'_>) {
        if !SharedTorrentField::any_asked(field) {
            return;
        }
        let shared = Self::of(items.iter().map(|item| JobId(item.id)).collect());
        for item in items {
            item.magnets = shared.clone();
        }
    }

    /// The magnet link of the torrent `id` as the caller may read it: from
    /// the share's one load when there is a share, else from a load of its
    /// own.
    pub async fn link(&self, ctx: &Context<'_>, id: u64) -> Result<String> {
        let scope = *ctx.data::<weaver_server_core::auth::CallerScope>()?;
        let service = service(ctx)?;
        let job_id = JobId(id);
        let found = match &self.0 {
            Some(shared) => shared
                .links
                .get_or_init(|| service.magnet_links(&shared.ids, scope))
                .await
                .get(&job_id)
                .cloned(),
            None => service.magnet_links(&[job_id], scope).await.remove(&job_id),
        };
        found.ok_or_else(|| not_found(format!("torrent {id} left before its link was read")))
    }

    /// The web seeds of the torrent `id`, whole: from the share's one load
    /// when there is a share, else from a load of its own.
    pub async fn web_seeds(&self, ctx: &Context<'_>, id: u64) -> Result<Vec<String>> {
        let service = service(ctx)?;
        let job_id = JobId(id);
        let found = match &self.0 {
            Some(shared) => shared
                .web_seeds
                .get_or_init(|| service.web_seeds_of(&shared.ids))
                .await
                .get(&job_id)
                .cloned(),
            None => service.web_seeds_of(&[job_id]).await.remove(&job_id),
        };
        found.ok_or_else(|| not_found(format!("torrent {id} left before its web seeds were read")))
    }

    /// The job the torrent `id` was made from, when that is of `kind` and
    /// while it is here: from the share's one load when there is a share,
    /// else from a load of its own.
    pub async fn source(
        &self,
        ctx: &Context<'_>,
        id: u64,
        kind: CrossSeedSourceKind,
    ) -> Result<Option<u64>> {
        let service = service(ctx)?;
        let job_id = JobId(id);
        let source = match &self.0 {
            Some(shared) => shared
                .sources
                .get_or_try_init(|| service.cross_seed_sources(&shared.ids))
                .await
                .map(|sources| sources.get(&job_id).copied()),
            None => service
                .cross_seed_sources(&[job_id])
                .await
                .map(|mut sources| sources.remove(&job_id)),
        };
        let source = source.map_err(state_error)?;
        Ok(source.and_then(|(of, source)| (of == kind).then_some(source.0)))
    }
}

impl std::fmt::Debug for QueueTorrentRows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("QueueTorrentRows")
    }
}

// A share of rows is how an item is read, not part of the item.
impl PartialEq for QueueTorrentRows {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl QueueTorrentRows {
    /// One share of the published rows for every torrent of `items`.
    pub fn share(items: &mut [crate::jobs::types::QueueItem]) {
        let ids: Vec<JobId> = items
            .iter()
            .filter(|item| item.protocol == crate::jobs::types::ProtocolGql::Torrent)
            .map(|item| JobId(item.id))
            .collect();
        if ids.is_empty() {
            return;
        }
        let shared = Self(Some(Arc::new(SharedRows {
            magnets: MagnetShare::of(ids.clone()),
            ids,
            rows: OnceLock::new(),
        })));
        for item in items {
            item.torrent_rows = shared.clone();
        }
    }
}

// The queue item `id`'s torrent, from the rows `rows` shares, or from its
// own row when none are shared. Never waits on the pipeline: the rows are
// the published ones `torrentRowUpdates` reads.
pub fn queue_torrent(
    ctx: &Context<'_>,
    rows: &QueueTorrentRows,
    id: u64,
) -> Result<Option<TorrentGql>> {
    refuse_off_row(&ctx.look_ahead(), "QueueItem.torrent")?;
    let Some(service) = ctx.data_opt::<TorrentService>() else {
        return Ok(None);
    };
    let snapshot = service.snapshot();
    let job_id = JobId(id);
    let magnets = rows
        .0
        .as_ref()
        .map_or_default(|shared| shared.magnets.clone());
    let row = match &rows.0 {
        Some(shared) => shared
            .rows
            .get_or_init(|| {
                snapshot
                    .rows_of(&shared.ids)
                    .into_iter()
                    .map(|row| (row.view.job_id, row))
                    .collect()
            })
            .get(&job_id)
            .cloned(),
        None => snapshot.rows_of([&job_id]).into_iter().next(),
    };
    Ok(row.map(|row| TorrentGql {
        magnets,
        ..TorrentGql::of(row.view.clone(), row.totals.one_file)
    }))
}

// A torrent's fields read on `torrent(id)` alone, refused under `under`, a
// list: `field` is the selection of one of its torrents. Asked before any
// read.
pub fn refuse_detail_only(field: &Lookahead<'_>, under: &str) -> Result<()> {
    for name in [
        TorrentField::Files,
        TorrentField::PeerConnections,
        TorrentField::CrossSeeds,
    ] {
        if name.asked(field) {
            return Err(on_detail_only(name.name(), under));
        }
    }
    let unpacking = TorrentField::Unpacking;
    let files = TorrentUnpackingField::Files;
    if files.asked(&unpacking.within(field)) {
        let name = format!("{}.{}", unpacking.name(), files.name());
        return Err(on_detail_only(&name, under));
    }
    Ok(())
}

// As `refuse_detail_only`, for a torrent read from its published row, which
// holds no trackers either: they are refused too, never shown as none.
pub fn refuse_off_row(field: &Lookahead<'_>, under: &str) -> Result<()> {
    refuse_detail_only(field, under)?;
    let trackers = TorrentField::Trackers;
    if trackers.asked(field) {
        return Err(on_detail_only(trackers.name(), under));
    }
    Ok(())
}

pub fn on_detail_only(name: &str, under: &str) -> graphql_turbo::Error {
    invalid_input(format!("{name} is read on torrent(id), not under {under}"))
}

// What an add reads its torrent for.
weaver_server_api_core::selected_field::selected_fields! {
    SubmitTorrentField of "SubmitTorrentResult" {
        Torrent => "torrent",
    }
}

pub fn action_error(error: ActionError) -> graphql_turbo::Error {
    let (code, message) = action_refusal(&error);
    graphql_error(code, message)
}

// The code and message a refused torrent action answers with, one torrent
// or a batch of them: the one mapping of action refusals to codes. A
// failure on its state is logged, and answered as any state failure is.
pub fn action_refusal(error: &ActionError) -> (RefusalCode, String) {
    let code = match error {
        ActionError::NotFound(_) => RefusalCode::NotFound,
        // No removal a caller asks for is held by a seeding goal's gate;
        // only a cancel Weaver decides on is. One that got here is refused
        // as the queue refuses it.
        ActionError::UnmetGoal(_) => RefusalCode::Conflict,
        ActionError::Invalid(_) | ActionError::Moving => RefusalCode::InvalidInput,
        ActionError::State(fault) => {
            tracing::error!(error = %fault, "torrent action failed on its state");
            return (RefusalCode::Internal, format!("database error: {fault}"));
        }
        ActionError::Unanswered(unanswered) => (*unanswered).into(),
        ActionError::Stopping => RefusalCode::Internal,
        ActionError::Forbidden(_) => RefusalCode::Forbidden,
        ActionError::Conflict(_) => RefusalCode::Conflict,
        ActionError::Rename(refusal) => rename_code(refusal.code),
    };
    (code, error.to_string())
}

// The code a refused rename answers with.
fn rename_code(code: RenameCode) -> RefusalCode {
    match code {
        RenameCode::InvalidName => RefusalCode::InvalidName,
        RenameCode::NoSuchPath => RefusalCode::NoSuchPath,
        RenameCode::NameTaken => RefusalCode::NameTaken,
        RenameCode::PaddingFile => RefusalCode::PaddingFile,
        RenameCode::LinkedPath => RefusalCode::LinkedPath,
        RenameCode::NoRootFolder => RefusalCode::NoRootFolder,
        RenameCode::SharedFile => RefusalCode::SharedFile,
        RenameCode::RenameFailed => RefusalCode::RenameFailed,
    }
}

/// Adds the torrent `request` names, and says how the add came out, for a
/// mutation that answers a `SubmitTorrentResult`.
pub async fn submitted(
    ctx: &Context<'_>,
    request: AddRequest,
    client_request_id: Option<String>,
) -> Result<SubmitTorrentResultGql> {
    // The add is a large future: on the heap, the resolver frames above it
    // do not each hold a copy.
    let (job_id, status) = match Box::pin(service(ctx)?.add(request)).await {
        Ok(job_id) => (job_id, SubmitTorrentStatusGql::Accepted),
        Err(AddError::Duplicate(existing)) => {
            let replay = same_request(ctx, existing, client_request_id.as_deref()).await?;
            let status = if replay {
                SubmitTorrentStatusGql::IdempotentReplay
            } else {
                SubmitTorrentStatusGql::Duplicate
            };
            (existing, status)
        }
        Err(error) => return Err(add_error(error)),
    };
    let torrent = read_torrent(
        ctx,
        &SubmitTorrentField::Torrent.within(&ctx.look_ahead()),
        job_id.0,
    )
    .await?
    .ok_or_else(|| not_found(format!("torrent {} left before it was read", job_id.0)))?;
    Ok(SubmitTorrentResultGql {
        accepted: status != SubmitTorrentStatusGql::Duplicate,
        status,
        torrent,
        client_request_id,
    })
}

// Whether an add refused as the torrent `existing` already is carries the
// client request id that torrent was added with. One read of its row's
// metadata, and only when the add carries an id.
async fn same_request(
    ctx: &Context<'_>,
    existing: JobId,
    client_request_id: Option<&str>,
) -> Result<bool> {
    let Some(asked) = client_request_id.map(str::trim).filter(|id| !id.is_empty()) else {
        return Ok(false);
    };
    let metadata = service(ctx)?
        .added_metadata(existing)
        .await
        .map_err(add_error)?;
    Ok(metadata
        .iter()
        .any(|(key, value)| key == CLIENT_REQUEST_ID_ATTRIBUTE_KEY && value == asked))
}

// A refused add's GraphQL error, under the one mapping of refusals to codes.
pub fn add_error(error: AddError) -> graphql_turbo::Error {
    crate::resolve::refusals::add_refusal_error(
        weaver_server_core::jobs::Protocol::Torrent,
        AddRefusal::from(error),
    )
}
