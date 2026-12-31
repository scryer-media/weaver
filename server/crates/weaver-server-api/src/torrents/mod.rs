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

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use graphql_turbo::{Context, Lookahead, Result};
use weaver_server_core::Protocol;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::torrents::model::CrossSeedSourceKind;
use weaver_server_core::torrents::service::listing::Shown;
use weaver_server_core::torrents::service::snapshot::TorrentRow;
use weaver_server_core::torrents::service::{ListError, NotReady, TorrentService, TorrentSettings};

use crate::auth::{graphql_error, invalid_input, not_found};
use crate::observability::state_error;
use crate::refusal_code::RefusalCode;
use types::TorrentGql;

// The torrent client. It starts with the server; the settings turn it on
// and off while it runs.
pub(crate) fn service<'a>(ctx: &'a Context<'_>) -> Result<&'a TorrentService> {
    ctx.data_opt::<TorrentService>().ok_or_else(|| {
        graphql_error(
            RefusalCode::Disabled(Protocol::Torrent.names().disabled_code),
            "the torrent client is not running",
        )
    })
}

// What a torrent selection is read for.
crate::selected_field::selected_fields! {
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
crate::selected_field::selected_fields! {
    SharedTorrentField of "Torrent" {
        MagnetLink => "magnetLink",
        WebSeeds => "webSeeds",
        CrossSeedOf => "crossSeedOf",
        CrossSeedUsenetJobId => "crossSeedUsenetJobId",
    }
}

// What a torrent's unpacking is read for.
crate::selected_field::selected_fields! {
    TorrentUnpackingField of "TorrentUnpacking" {
        Files => "files",
    }
}

// What one torrent's selection `field` shows beside its own fields. Its
// files are paged by their own read, so the view is read without them.
fn shown_of(field: &Lookahead<'_>) -> Shown {
    Shown {
        files: false,
        trackers: TorrentField::Trackers.asked(field),
        tags: TorrentField::Tags.asked(field),
        attributes: false,
    }
}

// The torrent `id`, reading only what `field`, its selection, shows.
async fn read_torrent(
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
    pub(crate) fn of(ids: Vec<JobId>) -> Self {
        Self(Some(Arc::new(SharedMagnets {
            ids,
            links: tokio::sync::OnceCell::new(),
            web_seeds: tokio::sync::OnceCell::new(),
            sources: tokio::sync::OnceCell::new(),
        })))
    }

    /// `items`, each holding one share of the links of them all, when
    /// `field`, the selection of one of them, asks for what is shared.
    fn share(items: &mut [TorrentGql], field: &Lookahead<'_>) {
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
    pub(crate) async fn link(&self, ctx: &Context<'_>, id: u64) -> Result<String> {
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
    pub(crate) async fn web_seeds(&self, ctx: &Context<'_>, id: u64) -> Result<Vec<String>> {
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
    pub(crate) async fn source(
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
    pub(crate) fn share(items: &mut [crate::jobs::types::QueueItem]) {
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
pub(crate) fn queue_torrent(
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

// The torrent `id` a mutation changed, as `field` selects it.
async fn changed_torrent(ctx: &Context<'_>, id: u64) -> Result<TorrentGql> {
    read_torrent(ctx, &ctx.look_ahead(), id)
        .await?
        .ok_or_else(|| not_found(format!("torrent {id} left before it was read")))
}

// A torrent's fields read on `torrent(id)` alone, refused under `under`, a
// list: `field` is the selection of one of its torrents. Asked before any
// read.
fn refuse_detail_only(field: &Lookahead<'_>, under: &str) -> Result<()> {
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
fn refuse_off_row(field: &Lookahead<'_>, under: &str) -> Result<()> {
    refuse_detail_only(field, under)?;
    let trackers = TorrentField::Trackers;
    if trackers.asked(field) {
        return Err(on_detail_only(trackers.name(), under));
    }
    Ok(())
}

fn on_detail_only(name: &str, under: &str) -> graphql_turbo::Error {
    invalid_input(format!("{name} is read on torrent(id), not under {under}"))
}

// After a tracker rule changes: the torrent client matches every torrent's
// trackers against the rules as they are now.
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

pub(crate) async fn reload_tracker_rules(ctx: &Context<'_>) -> Result<()> {
    if let Some(torrents) = ctx.data_opt::<TorrentService>() {
        torrents.reload_tracker_rules().await.map_err(|error| {
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
    }
    Ok(())
}

// After a settings or category change: the torrent client takes the
// settings as they are now.
pub(crate) async fn reconcile(ctx: &Context<'_>) -> Result<()> {
    if let Some(torrents) = ctx.data_opt::<TorrentService>() {
        let config = ctx.data::<weaver_server_core::settings::SharedConfig>()?;
        torrents
            .set_settings(TorrentSettings::of(&*config.read().await))
            .await;
    }
    Ok(())
}
