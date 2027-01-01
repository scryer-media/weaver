// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{ComplexObject, Context, Result, SimpleObject};
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_api_core::observability::with_timed_config_read;
use weaver_server_api_types::networking::ResolvedBy;
use weaver_server_core::proxies::TorrentScope;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::torrents::service::{TorrentRoute, updates::TorrentChanges};
use weaver_server_core::torrents::sessions::TorrentRouteReason;

use weaver_server_api_types::torrents::types::{
    TorrentExposureGql, TorrentGql, TorrentPortMappingGql, TorrentRouteReasonGql,
    TorrentRouteScopeGql,
};
/// A scope that runs on a torrent route: the default, or a category or
/// tracker rule.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentRouteUse", complex)]
pub struct TorrentRouteUseGql {
    /// What kind of scope it is.
    pub scope: TorrentRouteScopeGql,
    /// The category's or tracker rule's name; null for the default.
    pub name: Option<String>,
    #[graphql(skip)]
    pub of: TorrentScope,
}

#[ComplexObject]
impl TorrentRouteUseGql {
    /// The category, when the scope is a category's: read from the settings
    /// in memory, only when selected.
    #[graphql(guard = "AdminGuard")]
    async fn category(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<weaver_server_api_types::categories::types::Category>> {
        let TorrentScope::Category(id) = self.of else {
            return Ok(None);
        };
        let config = ctx.data::<SharedConfig>()?;
        Ok(
            with_timed_config_read(config, "torrents.route_use.category", |cfg| {
                cfg.categories
                    .iter()
                    .find(|category| category.id == id)
                    .map(weaver_server_api_types::categories::types::Category::from)
            })
            .await,
        )
    }

    /// The tracker rule, when the scope is a tracker rule's: read from the
    /// rules the torrent service holds in memory, only when selected.
    #[graphql(guard = "AdminGuard")]
    async fn tracker_rule(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<weaver_server_api_types::settings::types::TrackerRule>> {
        let TorrentScope::TrackerRule(id) = self.of else {
            return Ok(None);
        };
        Ok(weaver_server_api_types::resolve::torrents::service(ctx)?
            .tracker_rule(id)
            .map(Into::into))
    }
}

impl From<(TorrentScope, Option<String>)> for TorrentRouteUseGql {
    fn from((of, name): (TorrentScope, Option<String>)) -> Self {
        let scope = match of {
            TorrentScope::Default => TorrentRouteScopeGql::Default,
            TorrentScope::Category(_) => TorrentRouteScopeGql::Category,
            TorrentScope::TrackerRule(_) => TorrentRouteScopeGql::TrackerRule,
        };
        Self { scope, name, of }
    }
}

/// A torrent route and whether peers can reach its session.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentRoute")]
pub struct TorrentRouteGql {
    /// The route's key.
    pub key: String,
    /// The scopes that run on it.
    pub scopes: Vec<TorrentRouteUseGql>,
    /// Whether its session is open.
    pub open: bool,
    /// The address its session listens on, TCP's, and uTP's when `utp`.
    pub listen_address: Option<String>,
    /// Whether its session runs uTP.
    pub utp: bool,
    /// Its session's port mappings.
    pub mappings: Vec<TorrentPortMappingGql>,
    /// Its address as the internet sees it.
    pub external_addresses: Vec<String>,
    /// Why its session is closed: held closed, its leg down, or not opened
    /// as nothing has asked it to open. None while open.
    pub reason: Option<TorrentRouteReasonGql>,
    /// The cause behind `reason`, as the server logged it, when there is one.
    pub detail: Option<String>,
    /// Who resolves the names its sessions look up.
    pub resolved_by: Option<ResolvedBy>,
    /// What its session shows trackers and peers, while open.
    pub exposure: Option<TorrentExposureGql>,
}

impl From<TorrentRoute> for TorrentRouteGql {
    fn from(route: TorrentRoute) -> Self {
        let reason = route.down.or_else(|| match &route.session {
            Some(session) => session.held.clone(),
            None => Some(TorrentRouteReason::NotAskedToOpen.into()),
        });
        // A previous session can outlive the route becoming unavailable.
        let session = route.session.filter(|_| reason.is_none());
        let detail = reason
            .as_ref()
            .and_then(|failure| failure.detail.as_ref().map(ToString::to_string))
            .filter(|detail| !detail.is_empty());
        let reason = reason.map(|failure| failure.reason.into());
        Self {
            key: route.key.as_str().to_owned(),
            scopes: route.scopes.into_iter().map(Into::into).collect(),
            open: session.is_some(),
            listen_address: session
                .as_ref()
                .and_then(|session| session.listen)
                .map(|addr| addr.to_string()),
            utp: session.as_ref().is_some_and(|session| session.utp),
            mappings: session.as_ref().map_or_default(|session| {
                session.mappings.iter().cloned().map(Into::into).collect()
            }),
            exposure: session
                .as_ref()
                .and_then(|session| session.exposure)
                .map(Into::into),
            external_addresses: session.map_or_default(|session| {
                session.external.iter().map(ToString::to_string).collect()
            }),
            reason,
            detail,
            resolved_by: route.names.map(Into::into),
        }
    }
}

/// One page of `torrents`.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentPage")]
pub struct TorrentPageGql {
    /// The page's torrents.
    pub items: Vec<TorrentGql>,
    /// The `after` that asks for the next page; null on the last page.
    pub next_cursor: Option<String>,
}

/// What a `torrentRowUpdates` push carries.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentChanges")]
pub struct TorrentChangesGql {
    /// The first push: `torrents` is every followed torrent.
    pub full_update: bool,
    /// The torrents that changed or came.
    pub torrents: Vec<TorrentGql>,
    /// The ids of the torrents gone since the last push.
    pub removed_ids: Vec<u64>,
}

impl From<TorrentChanges> for TorrentChangesGql {
    fn from(changes: TorrentChanges) -> Self {
        Self {
            full_update: changes.full_update,
            torrents: changes
                .torrents
                .into_iter()
                .zip(changes.one_file)
                .map(|(view, one_file)| TorrentGql::of(view, one_file))
                .collect(),
            removed_ids: changes.removed.into_iter().map(|job_id| job_id.0).collect(),
        }
    }
}
