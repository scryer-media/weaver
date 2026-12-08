// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting run's lanes: each server of the live client that may be posted
// to, in the pool's order, each through its own posting route.

use weaver_nntp::BlockingPostLane;
use weaver_nntp::NntpClient;
use weaver_nntp::error::NntpError;
use weaver_nntp::pool::{RouteRole, ServerId};
use weaver_posting::{NoLane, PoolLanes, PostingLanes, StopSignal};

// The servers `client` may post to, and their connections in all.
pub fn posting_servers(client: &NntpClient) -> (Vec<ServerId>, usize) {
    let pool = client.pool();
    let servers: Vec<ServerId> = (0..pool.server_count())
        .filter(|&index| pool.posting_allowed(index))
        .map(ServerId)
        .collect();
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

impl PostingLanes for ServerLanes<'_> {
    // A lane from the first server that has one now. One that refuses the
    // job is passed over while another may still post; the job stops on a
    // refusal only when every server refused it.
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        let mut refused = None;
        let mut waiting = None;
        for server in &self.servers {
            match server.acquire(stop) {
                Ok(lane) => return Ok(lane),
                Err(NoLane::Ended) => return Err(NoLane::Ended),
                Err(stop @ NoLane::Stop { .. }) => {
                    refused.get_or_insert(stop);
                }
                Err(other) => {
                    // Contended asks again at once; Busy waits; a route with
                    // no leg up waits for one only when no server is busy.
                    match (&waiting, &other) {
                        (Some(NoLane::Contended), _) => {}
                        (Some(NoLane::Busy), NoLane::RouteDown) => {}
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

    // Any server's posting route coming back ends the wait.
    fn wait_route_up(&self, stop: &StopSignal) -> bool {
        self.client
            .pool()
            .wait_route_up(&self.ids, RouteRole::Post, stop.stopped())
    }

    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
        self.servers
            .iter()
            .any(|server| server.wait_for_room(error, stop))
    }
}
