// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Route placement during a pass over live torrents.

use super::{ExitPlan, RouteKey, RoutePlan, RoutingPolicy, TorrentScope};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Immutable for a scope's plan and all the torrents placed on it.
#[derive(Debug)]
pub struct RouteTopology {
    pub scope: TorrentScope,
    pub policy: RoutingPolicy,
    pub egress_id: u32,
    /// The route's exits, in order. Never empty.
    pub exits: Vec<ExitPlan>,
    pub(super) first_up: Option<usize>,
    pub(super) by_key: HashMap<RouteKey, usize>,
    pub(super) ids: HashSet<u32>,
    pub(super) pools: Vec<PoolIndex>,
}

#[derive(Default, Debug)]
pub(super) struct PoolIndex {
    pub(super) by_id: HashMap<u32, usize>,
    pub(super) by_key: HashMap<RouteKey, usize>,
    pub(super) up: Vec<usize>,
}

impl std::ops::Deref for RoutePlan {
    type Target = RouteTopology;

    fn deref(&self) -> &RouteTopology {
        &self.topology
    }
}

impl RouteTopology {
    pub(super) fn new(
        scope: TorrentScope,
        policy: RoutingPolicy,
        egress_id: u32,
        exits: Vec<ExitPlan>,
    ) -> Self {
        let mut by_key = HashMap::new();
        let mut ids = HashSet::new();
        let mut pools = Vec::with_capacity(exits.len());
        for (at, exit) in exits.iter().enumerate() {
            // A proxy can appear on several rungs. As in the ordered walk,
            // its first rung decides whether the torrent stays or moves.
            by_key.entry(exit.key.clone()).or_insert(at);
            let mut pool = PoolIndex::default();
            for (i, member) in exit.members.iter().enumerate() {
                by_key.entry(member.key.clone()).or_insert(at);
                ids.insert(member.id);
                pool.by_id.entry(member.id).or_insert(i);
                pool.by_key.entry(member.key.clone()).or_insert(i);
                if member.down.is_none() {
                    pool.up.push(i);
                }
            }
            pool.up.sort_by_key(|&i| exit.members[i].id);
            pools.push(pool);
        }
        Self {
            scope,
            policy,
            egress_id,
            first_up: exits.iter().position(|exit| exit.down.is_none()),
            exits,
            by_key,
            ids,
            pools,
        }
    }
}

// During one pass each scope has one plan, each exit at most one pool.
type Pool = (TorrentScope, usize);
type Rank = (usize, u32, usize); // load, proxy id, position in the pool

#[derive(Default)]
struct Ranking {
    ordered: BTreeSet<Rank>,
    changed: Vec<usize>,
}

/// Only build rankings for pools that actually need a placement. A session
/// may belong to several pools. On its first load change, remove its old
/// ranks and unsubscribe each pool until that pool needs the minimum again.
/// Subsequent moves on the session do no work for those pools.
pub(crate) struct Placements {
    load: HashMap<RouteKey, usize>,
    pools: HashMap<Pool, Ranking>,
    watchers: HashMap<RouteKey, Vec<(Pool, Rank)>>,
    #[cfg(test)]
    pub(super) refreshed: usize,
}

impl Placements {
    pub(crate) fn new(load: HashMap<RouteKey, usize>) -> Self {
        Self {
            load,
            pools: HashMap::new(),
            watchers: HashMap::new(),
            #[cfg(test)]
            refreshed: 0,
        }
    }

    fn least_loaded(&mut self, plan: &RoutePlan, at: usize) -> Option<usize> {
        let pool = (plan.scope, at);
        let ranking = self.pools.entry(pool).or_insert_with(|| Ranking {
            changed: plan.pools[at].up.clone(),
            ..Ranking::default()
        });
        for i in ranking.changed.drain(..) {
            #[cfg(test)]
            {
                self.refreshed += 1;
            }
            let member = &plan.exits[at].members[i];
            let count = self.load.get(&member.key).copied().unwrap_or(0);
            let rank = (count, member.id, i);
            ranking.ordered.insert(rank);
            self.watchers
                .entry(member.key.clone())
                .or_default()
                .push((pool, rank));
        }
        ranking.ordered.first().map(|&(_, _, i)| i)
    }

    fn changed(&mut self, key: &RouteKey) {
        if let Some(watchers) = self.watchers.get_mut(key) {
            for (pool, rank) in watchers.drain(..) {
                let ranking = self.pools.get_mut(&pool).expect("indexed pool");
                ranking.ordered.remove(&rank);
                ranking.changed.push(rank.2);
            }
        }
    }

    pub(crate) fn place(
        &mut self,
        plan: &RoutePlan,
        current: Option<&RouteKey>,
        pinned: Option<u32>,
    ) -> (RoutePlan, Option<u32>) {
        let (at, member, pin) = plan.stand(current, pinned, |at| self.least_loaded(plan, at));
        let placed = plan.on(at, member);
        if current != Some(&placed.key) {
            if let Some(key) = current
                && let Some(count) = self.load.get_mut(key)
            {
                *count = count.saturating_sub(1);
                self.changed(key);
            }
            *self.load.entry(placed.key.clone()).or_default() += 1;
            self.changed(&placed.key);
        }
        (placed, pin)
    }
}
