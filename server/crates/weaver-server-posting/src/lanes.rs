// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting run's lanes: each server of the live client that may be posted
// to, in the pool's order or the order the job chose, each through its own
// posting route.

use weaver_nntp::BlockingPostLane;
use weaver_nntp::NntpClient;
use weaver_nntp::error::NntpError;
use weaver_nntp::pool::{RouteRole, ServerId};
use weaver_nntp::transfer::StableServerId;
use weaver_posting::{NoLane, PoolLanes, PostingLanes, StopSignal};

// The servers `client` may post to, and their connections in all.
pub fn posting_servers(client: &NntpClient) -> (Vec<ServerId>, usize) {
    let pool = client.pool();
    let servers: Vec<ServerId> = (0..pool.server_count())
        .filter(|&index| pool.posting_allowed(index))
        .map(ServerId)
        .collect();
    with_connections(client, servers)
}

// The servers a job with `chosen` servers posts to through `client`, in the
// order it takes them, and their connections in all. A job that chose none
// posts to every server that may post, in the pool's order; one that chose
// some posts to those of them the client has and may post to, in its order,
// and to no other.
pub fn job_servers(chosen: &[u32], client: &NntpClient) -> (Vec<ServerId>, usize) {
    if chosen.is_empty() {
        return posting_servers(client);
    }
    let pool = client.pool();
    let servers: Vec<ServerId> = chosen
        .iter()
        .filter_map(|&id| pool.server_for_stable_id(StableServerId(id)))
        .filter(|server| pool.posting_allowed(server.0))
        .collect();
    with_connections(client, servers)
}

fn with_connections(client: &NntpClient, servers: Vec<ServerId>) -> (Vec<ServerId>, usize) {
    let pool = client.pool();
    let connections = servers
        .iter()
        .map(|&server| pool.configured_connections(server).unwrap_or(0))
        .sum();
    (servers, connections)
}

pub struct ServerLanes<'a> {
    client: &'a NntpClient,
    ids: Vec<ServerId>,
    servers: Vec<PoolLanes<'a>>,
}

impl<'a> ServerLanes<'a> {
    pub fn new(client: &'a NntpClient, servers: &[ServerId]) -> Self {
        Self {
            client,
            ids: servers.to_vec(),
            servers: servers
                .iter()
                .map(|&server| PoolLanes::new(client, server))
                .collect(),
        }
    }
}

impl ServerLanes<'_> {
    // A lane from the first of the servers, or of `only` when given, that
    // has one now.
    fn acquire_among(
        &self,
        only: Option<&[ServerId]>,
        stop: &StopSignal,
    ) -> Result<BlockingPostLane, NoLane> {
        let mut refused = None;
        let mut waiting = None;
        for (id, server) in self.ids.iter().zip(&self.servers) {
            if only.is_some_and(|only| !only.contains(id)) {
                continue;
            }
            match server.acquire(stop) {
                Ok(lane) => return Ok(lane),
                Err(NoLane::Ended) => return Err(NoLane::Ended),
                Err(stop @ NoLane::Stop { .. }) => {
                    refused.get_or_insert(stop);
                }
                Err(other) => {
                    // Contended asks again at once; Busy waits; Full waits
                    // for a permit, held only when no server recalled an
                    // idle lane for it; a route with no leg up waits for one
                    // only when no server is busy or full.
                    match (&waiting, &other) {
                        (Some(NoLane::Contended), _) => {}
                        (Some(NoLane::Busy), NoLane::RouteDown | NoLane::Full { .. }) => {}
                        (Some(NoLane::Full { .. }), NoLane::RouteDown) => {}
                        (
                            Some(NoLane::Full {
                                recalled: before,
                                servers,
                            }),
                            NoLane::Full {
                                recalled: now,
                                servers: more,
                            },
                        ) => {
                            waiting = Some(NoLane::Full {
                                recalled: *before || *now,
                                servers: servers.iter().chain(more).copied().collect(),
                            });
                        }
                        _ => waiting = Some(other),
                    }
                }
            }
        }
        match (waiting, refused) {
            (Some(waiting), _) => Err(waiting),
            (None, Some(refused)) => Err(refused),
            (None, None) => Err(NoLane::Busy),
        }
    }
}

impl PostingLanes for ServerLanes<'_> {
    // A lane from the first server that has one now. One that refuses the
    // job is passed over while another may still post; the job stops on a
    // refusal only when every server refused it.
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        self.acquire_among(None, stop)
    }

    fn servers(&self) -> Vec<ServerId> {
        self.ids.clone()
    }

    fn acquire_from(
        &self,
        servers: &[ServerId],
        stop: &StopSignal,
    ) -> Result<BlockingPostLane, NoLane> {
        self.acquire_among(Some(servers), stop)
    }
    // Any server's posting route coming back ends the wait.
    fn wait_route_up(&self, stop: &StopSignal) -> bool {
        self.client
            .pool()
            .wait_route_up(&self.ids, RouteRole::Post, stop.stopped())
    }

    // A permit coming back on any of the full servers ends the wait.
    fn wait_for_lane(&self, servers: &[ServerId], stop: &StopSignal) -> bool {
        !stop.is_stopped()
            && self
                .client
                .pool()
                .wait_permit_returned(servers, stop.stopped())
    }

    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
        self.servers
            .iter()
            .any(|server| server.wait_for_room(error, stop))
    }
}
