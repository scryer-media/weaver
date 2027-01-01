// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Finding an SMB server on the local network, and a share on a server.

use std::sync::{Arc, OnceLock};

use graphql_turbo::{Context, Enum, InputObject, Object, Result, SimpleObject};
use weaver_server_core::SchedulerHandle;
use weaver_server_core::proxies::Consumer;
use weaver_server_core::shares::discovery::{
    FoundBy, FoundServer, SearchOutcome, SearchState, ServerSearch, ServerSearches,
};
use weaver_server_core::shares::{
    About, DEFAULT_SMB_PORT, RoutedLister, SendOutcome, ShareHost, ShareLister,
    SharesPersistenceQueries, list_host_shares,
};

use crate::smb_shares::SmbShareTestOutcome;
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_api_core::observability::refusal_error;
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_shared::shares::{ShareRefusal, stored};

/// Where the search for SMB servers stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum SmbServerSearchState {
    /// No search was made, or what it found is no longer kept.
    Idle,
    Running,
    Done,
}

/// What a finished search for SMB servers came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum SmbServerSearchOutcome {
    /// The search asked and listened. It may have found nothing.
    Ok,
    /// The route of the search is down.
    RouteDown,
    /// The route of the search leaves through a proxy, which reaches no
    /// server by asking the local network.
    RouteCannotDiscover,
    /// The system opened no socket for the search, or let none send.
    SocketRefused,
}

/// How a server answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum SmbServerFoundVia {
    Mdns,
    WsDiscovery,
}

/// A server that answered a search. What it says of itself is not proven.
#[derive(Debug, Clone, SimpleObject)]
pub struct SmbServerFound {
    /// Names the server within its search.
    pub id: u32,
    pub addresses: Vec<String>,
    pub port: u16,
    pub name: Option<String>,
    pub workgroup: Option<String>,
    pub domain: Option<String>,
    pub via: Vec<SmbServerFoundVia>,
}

impl From<FoundServer> for SmbServerFound {
    fn from(found: FoundServer) -> Self {
        let FoundServer {
            id,
            addresses,
            port,
            name,
            workgroup,
            domain,
            via,
        } = found;
        Self {
            id,
            addresses: addresses.iter().map(ToString::to_string).collect(),
            port,
            name,
            workgroup,
            domain,
            via: via
                .into_iter()
                .map(|via| match via {
                    FoundBy::Mdns => SmbServerFoundVia::Mdns,
                    FoundBy::WsDiscovery => SmbServerFoundVia::WsDiscovery,
                })
                .collect(),
        }
    }
}

/// The search for SMB servers on the local network. What it found is kept in
/// memory for 10 minutes.
#[derive(Debug, Clone, SimpleObject)]
pub struct SmbServerSearch {
    pub state: SmbServerSearchState,
    /// Null until the search is done.
    pub outcome: Option<SmbServerSearchOutcome>,
    /// In the order they first answered.
    pub servers: Vec<SmbServerFound>,
    /// Answers of servers past the most a search holds.
    pub dropped: u32,
}

impl From<ServerSearch> for SmbServerSearch {
    fn from(search: ServerSearch) -> Self {
        let ServerSearch {
            state,
            outcome,
            servers,
            dropped,
        } = search;
        Self {
            state: match state {
                SearchState::Idle => SmbServerSearchState::Idle,
                SearchState::Running => SmbServerSearchState::Running,
                SearchState::Done => SmbServerSearchState::Done,
            },
            outcome: outcome.map(|outcome| match outcome {
                SearchOutcome::Ok => SmbServerSearchOutcome::Ok,
                SearchOutcome::RouteDown => SmbServerSearchOutcome::RouteDown,
                SearchOutcome::RouteCannotDiscover => SmbServerSearchOutcome::RouteCannotDiscover,
                SearchOutcome::SocketRefused => SmbServerSearchOutcome::SocketRefused,
            }),
            servers: servers.into_iter().map(SmbServerFound::from).collect(),
            dropped,
        }
    }
}

// The one search service, made when it is first asked for: the routes it
// runs on are set after the schema is built.
#[derive(Default)]
pub struct SearchSlot(OnceLock<ServerSearches>);

fn searches(ctx: &Context<'_>) -> Result<ServerSearches> {
    // A test's own service, over its own network.
    if let Some(searches) = ctx.data_opt::<ServerSearches>() {
        return Ok(searches.clone());
    }
    let runtime = weaver_server_api_shared::routes::runtime(ctx)?;
    Ok(ctx
        .data::<SearchSlot>()?
        .0
        .get_or_init(|| ServerSearches::new(runtime))
        .clone())
}

/// The server to list the shares of: a saved share's, with the account saved
/// for it, or one that is not saved, with the account given.
#[derive(InputObject)]
pub struct SmbHostSharesInput {
    /// A saved share. No other field goes with it.
    pub share_id: Option<u32>,
    pub host: Option<String>,
    /// 445 when left out.
    pub port: Option<u16>,
    pub username: Option<String>,
    /// Empty for a local account on the server.
    pub domain: Option<String>,
    pub password: Option<String>,
}

// Which server an input means.
enum Asked {
    Saved(u32),
    Unsaved(ShareHost),
}

impl SmbHostSharesInput {
    fn asked(self) -> std::result::Result<Asked, ShareRefusal> {
        let Self {
            share_id,
            host,
            port,
            username,
            domain,
            password,
        } = self;
        if let Some(id) = share_id {
            let alone = host.is_none()
                && port.is_none()
                && username.is_none()
                && domain.is_none()
                && password.is_none();
            return if alone {
                Ok(Asked::Saved(id))
            } else {
                Err(ShareRefusal::HostAmbiguous)
            };
        }
        let trimmed = |text: Option<String>| text.unwrap_or_default().trim().to_owned();
        let host = ShareHost {
            consumer: Consumer::ShareDiscovery,
            host: trimmed(host),
            port: port.unwrap_or(DEFAULT_SMB_PORT),
            username: trimmed(username),
            domain: trimmed(domain),
            password: password.unwrap_or_default(),
            require_encryption: false,
        };
        host.validate().map_err(ShareRefusal::Invalid)?;
        Ok(Asked::Unsaved(host))
    }
}

/// The shares a server has.
#[derive(Debug, Clone, SimpleObject)]
pub struct SmbHostSharesResult {
    pub outcome: SmbShareTestOutcome,
    /// The names of the server's disk shares, hidden ones left out; at most
    /// 1000. Empty unless the outcome is OK.
    pub shares: Vec<String>,
}

#[derive(Default)]
pub struct SmbDiscoveryQuery;

#[Object]
impl SmbDiscoveryQuery {
    /// The search for SMB servers that is running, or the last one while
    /// what it found is kept.
    #[graphql(guard = "AdminGuard")]
    async fn smb_server_search(&self, ctx: &Context<'_>) -> Result<SmbServerSearch> {
        Ok(searches(ctx)?.current().into())
    }
}

#[derive(Default)]
pub struct SmbDiscoveryMutation;

#[Object]
impl SmbDiscoveryMutation {
    /// Search the local network for SMB servers, for 4 seconds, on the route
    /// saved for the search. Answers at once with the search it started, or
    /// with the one already running.
    #[graphql(guard = "AdminGuard")]
    async fn find_smb_servers(&self, ctx: &Context<'_>) -> Result<SmbServerSearch> {
        searches(ctx)?
            .start()
            .map(SmbServerSearch::from)
            .map_err(|refused| {
                weaver_server_api_core::auth::graphql_error(
                    RefusalCode::Internal,
                    refused.to_string(),
                )
            })
    }

    /// Sign in to a server and list its shares. A saved share's server is
    /// reached on that share's route, any other on the route of the search
    /// for servers. The password given is not stored.
    #[graphql(guard = "AdminGuard")]
    async fn smb_host_shares(
        &self,
        ctx: &Context<'_>,
        input: SmbHostSharesInput,
    ) -> Result<SmbHostSharesResult> {
        let host = match input.asked().map_err(refusal_error)? {
            Asked::Unsaved(host) => host,
            Asked::Saved(id) => ShareHost::saved(
                stored(ctx, "smb_shares.list_host", move |db| db.share(id))
                    .await?
                    .ok_or_else(|| refusal_error(ShareRefusal::NotFound))?,
            ),
        };
        let lister = match ctx.data_opt::<Arc<dyn ShareLister>>() {
            Some(lister) => Arc::clone(lister),
            None => match ctx.data::<SchedulerHandle>()?.proxy_runtime() {
                Some(runtime) => Arc::new(RoutedLister(Arc::clone(&runtime.network))),
                None => {
                    return Ok(SmbHostSharesResult {
                        outcome: SmbShareTestOutcome::RouteDown,
                        shares: Vec::new(),
                    });
                }
            },
        };
        Ok(match list_host_shares(&*lister, &host).await {
            Ok(shares) => SmbHostSharesResult {
                outcome: SmbShareTestOutcome::Ok,
                shares,
            },
            Err(error) => SmbHostSharesResult {
                outcome: SendOutcome::of(error, About::Whole(&host.host)).into(),
                shares: Vec::new(),
            },
        })
    }
}
