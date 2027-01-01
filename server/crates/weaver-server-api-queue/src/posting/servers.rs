// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The servers a posting job posts to, and the route each one's posts take,
// read from the saved settings: the servers from the shared configuration,
// their routes from the database in one keyed read. Nothing here asks the
// posting runner or the pipeline. A job that chose servers lists those, in
// its order; one that chose none lists each server that may post.

use std::sync::Arc;

use graphql_turbo::{Context, Enum, Result, SimpleObject};
use tokio::sync::OnceCell;
use weaver_server_core::Database;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::proxies::{Consumer, ProxiesPersistenceQueries};
use weaver_server_core::settings::SharedConfig;

use weaver_server_api_core::observability::spawn_blocking_db;
use weaver_server_api_types::networking::RouteGql;

/// Which of a server's routes its posts take.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "PostingRouteKind")]
pub enum PostingRouteKindGql {
    /// The server's own posting route.
    PostingRoute,
    /// The server's download route: it has no posting route saved.
    DownloadRoute,
}

/// A server a posting job posts to, and the route its posts take.
#[derive(Clone, SimpleObject)]
#[graphql(name = "PostingServerRoute")]
pub struct PostingServerRouteGql {
    /// The server's id, as `Server.id`.
    pub server_id: u32,
    /// The server's host, as `Server.host`.
    pub host: String,
    /// Whether its posts take its own posting route or its download route.
    pub route_kind: PostingRouteKindGql,
    /// The route its posts take, as `Server.postingRoute` or `Server.route`
    /// gives it. Null for a key below Admin, which `servers` does not
    /// answer.
    pub route: Option<RouteGql>,
    /// Whether it can be posted to now: it is active and allows posting. A
    /// server a job chose that cannot is listed with false, and the job
    /// posts to none of them until one can.
    pub may_post: bool,
}

/// The configured servers, loaded once for every field of one request that
/// shares this handle, and only when one of those fields is asked for.
#[derive(Clone, Default)]
pub struct PostingServers(Arc<OnceCell<Vec<PostingServerRouteGql>>>);

impl std::fmt::Debug for PostingServers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostingServers")
            .field("loaded", &self.0.initialized())
            .finish()
    }
}

impl PostingServers {
    /// The servers a job that `chose` servers posts to, loaded on the first
    /// call. Chose none: each server that may post, in the order the pool
    /// takes them. Chose some: those of them that exist, in its order,
    /// whether or not they may post now. `ctx` is the context of the field
    /// that holds the list: a route is read only when that field selects
    /// `route` and the caller holds an Admin key.
    pub async fn get(
        &self,
        ctx: &Context<'_>,
        chose: &[u32],
    ) -> Result<Vec<PostingServerRouteGql>> {
        let servers = self.0.get_or_try_init(|| load(ctx)).await?;
        if chose.is_empty() {
            return Ok(servers
                .iter()
                .filter(|server| server.may_post)
                .cloned()
                .collect());
        }
        Ok(chose
            .iter()
            .filter_map(|&id| servers.iter().find(|server| server.server_id == id))
            .cloned()
            .collect())
    }
}

weaver_server_api_core::selected_field::selected_fields! {
    PostingServerField of "PostingServerRoute" {
        Route => "route",
    }
}

// Every configured server by its saved settings, in the order the pool
// takes them (priority, then id); each with whether it may post (active and
// allowed to post) and the route its posts take. The posting switch is not
// read: while it is off nothing posts, and these are the servers a job
// posts to once it is on.
async fn load(ctx: &Context<'_>) -> Result<Vec<PostingServerRouteGql>> {
    let admin = ctx
        .data_opt::<CallerScope>()
        .is_some_and(CallerScope::is_admin);
    let with_route = admin && PostingServerField::Route.asked(&ctx.look_ahead());
    let mut servers: Vec<(u32, u32, String, bool)> = {
        let config = ctx.data::<SharedConfig>()?.read().await;
        config
            .servers
            .iter()
            .map(|server| {
                (
                    server.priority,
                    server.id,
                    server.host.clone(),
                    server.active && server.posting_allowed,
                )
            })
            .collect()
    };
    if servers.is_empty() {
        return Ok(Vec::new());
    }
    servers.sort_by_key(|&(priority, id, _, _)| (priority, id));
    let mut consumers: Vec<Consumer> = servers
        .iter()
        .map(|&(_, id, _, _)| Consumer::Post(id))
        .collect();
    if with_route {
        consumers.extend(servers.iter().map(|&(_, id, _, _)| Consumer::Server(id)));
    }
    let db = ctx.data::<Database>()?.clone();
    let mut saved = spawn_blocking_db("posting.server_routes", move || {
        db.saved_routing_policies(&consumers)
    })
    .await?;
    Ok(servers
        .into_iter()
        .map(|(_, id, host, may_post)| {
            let posting = saved.remove(&Consumer::Post(id).key());
            let route_kind = if posting.is_some() {
                PostingRouteKindGql::PostingRoute
            } else {
                PostingRouteKindGql::DownloadRoute
            };
            // A server's download route never saved is the default one,
            // as `Server.route` reads it.
            let route = with_route.then(|| {
                posting
                    .or_else(|| saved.remove(&Consumer::Server(id).key()))
                    .unwrap_or_default()
                    .into()
            });
            PostingServerRouteGql {
                server_id: id,
                host,
                route_kind,
                route,
                may_post,
            }
        })
        .collect())
}
