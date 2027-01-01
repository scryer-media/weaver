// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::proxies::RoutingState;
use graphql_turbo::{Context, Enum, Result, SimpleObject};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_core::Database;
use weaver_server_core::proxies::{Consumer, LegPath, ProxiesPersistenceQueries};
use weaver_server_core::rss::SearchTimings;

/// How often each source is searched for cross-seeds, and for what. The same
/// for every source; no setting changes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "CrossSeedSearchTimings")]
pub struct CrossSeedSearchTimingsGql {
    /// Between two requests to one source, whatever they are for.
    pub spacing_seconds: u32,
    /// The most one sweep of a source searches for, torrents and Usenet jobs
    /// together.
    pub sweep_search_count: u32,
    /// Between the starts of two sweeps of a source.
    pub sweep_period_seconds: u32,
    /// How long what was searched for is not searched for again.
    pub search_again_after_days: u32,
    /// How long after its first search it is still searched for.
    pub searched_for_days: u32,
}

impl From<SearchTimings> for CrossSeedSearchTimingsGql {
    fn from(timings: SearchTimings) -> Self {
        Self {
            spacing_seconds: timings.spacing_secs,
            sweep_search_count: timings.sweep_searchees,
            sweep_period_seconds: timings.sweep_every_secs,
            search_again_after_days: timings.search_again_days,
            searched_for_days: timings.searched_for_days,
        }
    }
}

/// Whether the search sources can be asked, on the cross-seed search route
/// and no other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSearchRoute")]
pub enum CrossSeedSearchRouteGql {
    Open,
    /// No route was saved for it: nothing is asked before one is.
    NotSaved,
    /// Its route is closed, down or being changed.
    Down,
}

impl CrossSeedSearchRouteGql {
    pub async fn read(ctx: &Context<'_>) -> Result<Self> {
        let consumer = Consumer::CrossSeedSearch;
        let db = ctx.data::<Database>()?.clone();
        let saved =
            spawn_blocking_with(move || db.saved_routing_policy(consumer), state_error).await?;
        let Some(route) = saved.map(|policy| policy.route()) else {
            return Ok(Self::NotSaved);
        };
        let closed = route.legs.iter().all(|leg| match &leg.path {
            LegPath::Direct => false,
            LegPath::Ladder {
                rungs,
                direct_fallback,
            } => rungs.is_empty() && !direct_fallback,
        });
        // One being changed has no state: nothing leaves on it now.
        Ok(match crate::resolve::routes::status_for(ctx, consumer) {
            Ok(status) if !closed => match status.state {
                RoutingState::Idle | RoutingState::Proxy | RoutingState::Direct => Self::Open,
                RoutingState::Blocked => Self::Down,
            },
            Ok(_) | Err(_) => Self::Down,
        })
    }
}
