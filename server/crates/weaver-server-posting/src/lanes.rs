// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting run's lanes: each server of the live client that may be posted
// to, in the pool's order or the order the job chose, each through its own
// posting route. A job that chose servers posts to those alone. Whenever the
// client in force is another than the one the lanes come from (any rebuild
// of the servers, whatever it changed), the lanes switch to it: the engine
// gives every lane back first, and no lane opens on the client left behind.
// A posting lane counts against its server's one connection limit, so a
// lane must come from the pool that limit is kept in. An edit that does not
// rebuild the client changes nothing here.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use weaver_nntp::BlockingPostLane;
use weaver_nntp::NntpClient;
use weaver_nntp::error::NntpError;
use weaver_nntp::pool::{RouteRole, ServerId, ServerIdentity};
use weaver_nntp::transfer::StableServerId;
use weaver_posting::{NoLane, PoolLanes, PostingLanes, StopSignal};

use crate::service::{LiveJob, NntpSource, StopReason};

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

// One server the job posts to: the one the pool counts as the same across
// a rebuild (its stable id, host, port and account), and its connections.
struct Posting {
    server: ServerIdentity,
    connections: usize,
}

// The client lanes come from, and the servers of it the job posts to, in
// the order it takes them (see `job_servers`).
struct Generation {
    client: Option<Arc<NntpClient>>,
    ids: Vec<ServerId>,
    posting: Vec<(ServerId, Posting)>,
}

impl Generation {
    fn of(client: Option<Arc<NntpClient>>, chosen: &[u32]) -> Self {
        let Some(found) = client.as_deref() else {
            return Self {
                client,
                ids: Vec::new(),
                posting: Vec::new(),
            };
        };
        let (ids, _) = job_servers(chosen, found);
        let pool = found.pool();
        let identities = pool.server_identities();
        let posting = ids
            .iter()
            .filter_map(|&server| {
                Some((
                    server,
                    Posting {
                        server: identities.get(server.0)?.clone(),
                        connections: pool.configured_connections(server).unwrap_or(0),
                    },
                ))
            })
            .collect();
        Self {
            client,
            ids,
            posting,
        }
    }

    // Whether lanes may come from it at all.
    fn posts(&self) -> bool {
        self.posting
            .iter()
            .map(|(_, server)| server.connections)
            .sum::<usize>()
            > 0
    }
}

// The lanes of one run, from the client in force.
pub(crate) struct LiveLanes {
    source: NntpSource,
    live: Arc<LiveJob>,
    // The ids of the servers the job chose, in its order; empty for every
    // server that may post.
    chosen: Vec<u32>,
    current: RwLock<Arc<Generation>>,
    // A change was rung and the engine has not asked of it yet.
    rung: AtomicBool,
    ring: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl LiveLanes {
    // Lanes from `client`, the servers of it the job with `chosen` servers
    // posts to, until the settings in `source` call for others.
    pub(crate) fn new(
        source: NntpSource,
        client: Arc<NntpClient>,
        live: Arc<LiveJob>,
        chosen: Vec<u32>,
    ) -> Self {
        let current = Generation::of(Some(client), &chosen);
        Self {
            source,
            live,
            chosen,
            current: RwLock::new(Arc::new(current)),
            rung: AtomicBool::new(false),
            ring: Mutex::new(None),
        }
    }

    // The client may have changed: the engine hears of it.
    pub(crate) fn notice(&self) {
        self.rung.store(true, Ordering::Release);
        let ring = self
            .ring
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(ring) = ring {
            ring();
        }
    }

    fn generation(&self) -> Arc<Generation> {
        Arc::clone(&self.current.read().unwrap_or_else(PoisonError::into_inner))
    }

    // Whether the client in force is another than the one `generation`
    // comes from: one read of the source.
    fn stale(&self, generation: &Generation) -> bool {
        let now = (self.source)();
        !match (&now, &generation.client) {
            (Some(now), Some(then)) => Arc::ptr_eq(now, then),
            (None, None) => true,
            _ => false,
        }
    }

    // A lane from the first of the servers, or of `only` when given, that
    // has one now. None opens on a client a rebuild left behind: the change
    // is rung, and the lane waits for the switch.
    fn acquire_among(
        &self,
        only: Option<&[ServerId]>,
        stop: &StopSignal,
    ) -> Result<BlockingPostLane, NoLane> {
        let generation = self.generation();
        if self.stale(&generation) {
            self.notice();
            return Err(NoLane::Busy);
        }
        let Some(client) = &generation.client else {
            return Err(NoLane::Busy);
        };
        acquire_among(client, &generation.ids, only, stop)
    }
}

// A lane from the first of `ids`, or of `only` when given, that has one now.
// A server that refuses the job is answered at once, so the job sets it
// aside and asks the others; servers whose dial failed are answered before
// any wait, so each backs off and the others are asked.
fn acquire_among(
    client: &NntpClient,
    ids: &[ServerId],
    only: Option<&[ServerId]>,
    stop: &StopSignal,
) -> Result<BlockingPostLane, NoLane> {
    let mut failed: Vec<ServerId> = Vec::new();
    let mut waiting = None;
    for &id in ids {
        if only.is_some_and(|only| !only.contains(&id)) {
            continue;
        }
        match PoolLanes::new(client, id).acquire(stop) {
            Ok(lane) => return Ok(lane),
            Err(NoLane::Ended) => return Err(NoLane::Ended),
            Err(stop @ NoLane::Stop { .. }) => return Err(stop),
            Err(NoLane::DialFailed { servers }) => failed.extend(servers),
            Err(other) => {
                // Contended asks again at once; Busy and HeldOff wait; Full waits
                // for a permit; a route with no leg that carries waits for
                // one only when every server asked answered so: a server
                // that is busy or full can still post, and is waited on.
                // A server out after it refused the pool's login is the
                // answer only when no other server gives another.
                match (&waiting, &other) {
                    (Some(NoLane::Contended), _) => {}
                    (Some(_), NoLane::RefusalWait { .. }) => {}
                    (
                        Some(NoLane::Busy | NoLane::HeldOff),
                        NoLane::RouteDown | NoLane::Full { .. },
                    ) => {}
                    (Some(NoLane::Full { .. }), NoLane::RouteDown) => {}
                    (
                        Some(NoLane::Full {
                            recalled: before,
                            by_others: others_before,
                            servers,
                        }),
                        NoLane::Full {
                            recalled: now,
                            by_others: others_now,
                            servers: more,
                        },
                    ) => {
                        waiting = Some(NoLane::Full {
                            recalled: *before || *now,
                            by_others: *others_before || *others_now,
                            servers: servers.iter().chain(more).copied().collect(),
                        });
                    }
                    _ => waiting = Some(other),
                }
            }
        }
    }
    if !failed.is_empty() {
        return Err(NoLane::DialFailed { servers: failed });
    }
    Err(waiting.unwrap_or(NoLane::Busy))
}

impl PostingLanes for LiveLanes {
    // A lane from the first server that has one now. One that refuses the
    // job is answered so the job asks no more of it; the job is held only
    // when every server it may post to refused it.
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        self.acquire_among(None, stop)
    }

    fn servers(&self) -> Vec<ServerId> {
        self.generation().ids.clone()
    }

    fn stable_ids(&self) -> Vec<(ServerId, StableServerId)> {
        let generation = self.generation();
        let Some(client) = generation.client.as_deref() else {
            return Vec::new();
        };
        let identities = client.pool().server_identities();
        generation
            .ids
            .iter()
            .filter_map(|&id| {
                identities
                    .get(id.0)
                    .map(|identity| (id, identity.stable_id))
            })
            .collect()
    }

    fn acquire_from(
        &self,
        servers: &[ServerId],
        stop: &StopSignal,
    ) -> Result<BlockingPostLane, NoLane> {
        self.acquire_among(Some(servers), stop)
    }

    // Any server's posting route coming back ends the wait. Only asked when
    // every server's route is down: a lane asked of some servers alone waits
    // for the others' backoff instead (see the poster).
    fn wait_route_up(&self, stop: &StopSignal) -> bool {
        let generation = self.generation();
        generation.client.as_ref().is_some_and(|client| {
            client
                .pool()
                .wait_route_up(&generation.ids, RouteRole::Post, stop.stopped())
        })
    }

    // A permit coming back on any of the full servers ends the wait.
    fn wait_for_lane(&self, servers: &[ServerId], stop: &StopSignal) -> bool {
        let generation = self.generation();
        !stop.is_stopped()
            && generation
                .client
                .as_ref()
                .is_some_and(|client| client.pool().wait_permit_returned(servers, stop.stopped()))
    }

    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
        let generation = self.generation();
        let Some(client) = &generation.client else {
            return false;
        };
        generation
            .ids
            .iter()
            .any(|&server| PoolLanes::new(client, server).wait_for_room(error, stop))
    }

    fn on_change(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        *self.ring.lock().unwrap_or_else(PoisonError::into_inner) = Some(wake);
    }

    fn changed(&self) -> bool {
        self.rung.swap(false, Ordering::AcqRel)
    }

    fn switch_due(&self) -> bool {
        self.stale(&self.generation())
    }

    // No switch runs while a lane is being opened, so the lane came from
    // the current generation: it is in force while that one is.
    fn in_force(&self) -> bool {
        if self.stale(&self.generation()) {
            self.notice();
            return false;
        }
        true
    }

    // The client in force, from here on. With no server left that the job
    // may post to (of those it chose, when it chose some), the run stops,
    // and the job waits as any job does when no server may post.
    fn switch(&self) -> Vec<Option<ServerId>> {
        let next = Generation::of((self.source)(), &self.chosen);
        let old = self.generation();
        // By each old server's id: its id now, when it still posts.
        let mut by_id = vec![None; old.ids.iter().map(|id| id.0 + 1).max().unwrap_or(0)];
        for (id, before) in &old.posting {
            by_id[id.0] = next
                .posting
                .iter()
                .find(|(_, now)| now.server == before.server)
                .map(|(id, _)| *id);
        }
        let posts = next.posts();
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(next);
        if !posts {
            self.live.stop(StopReason::NoServer);
        }
        by_id
    }
}

#[cfg(test)]
mod tests {
    use weaver_nntp::pool_fixtures::{FixtureServer, pool_client_of, runtime, scripted_route};

    use super::*;

    // The order across a job's servers: a route with no leg that carries is
    // the answer only when every server asked has one; a server that is full
    // or busy can still post, and is the answer, whoever holds its permits.
    #[test]
    fn a_route_down_is_the_answer_only_when_every_server_is_down() {
        let runtime = runtime();
        let (download, _) = scripted_route(&runtime, vec![1]);
        let (other_download, _) = scripted_route(&runtime, vec![1]);
        let (post, post_route) = scripted_route(&runtime, vec![0]);
        let (other_post, other_post_route) = scripted_route(&runtime, vec![1]);
        // Nothing is dialled: every answer comes before a dial.
        let client = pool_client_of(vec![
            FixtureServer {
                port: 9,
                stable_id: 1,
                max_connections: 1,
                download,
                post: Some(post),
                posting_allowed: true,
            },
            FixtureServer {
                port: 9,
                stable_id: 2,
                max_connections: 1,
                download: other_download,
                post: Some(other_post),
                posting_allowed: true,
            },
        ]);
        let pool = client.pool();
        let ids = [ServerId(0), ServerId(1)];
        let stop = StopSignal::new();

        // The first server's route is down; a download holds the second's
        // one permit: connections all taken, on the second.
        let download_lane = pool.hold_download_lane_for_test(ServerId(1)).unwrap();
        match acquire_among(&client, &ids, None, &stop) {
            Err(NoLane::Full {
                by_others: true,
                servers,
                ..
            }) => assert_eq!(servers, vec![ServerId(1)]),
            other => panic!("{:?}", other.err()),
        }
        drop(download_lane);

        // The job's own lane holds it: still the second, not reported.
        let own = pool.hold_post_lane_for_test(ServerId(1)).unwrap();
        assert!(matches!(
            acquire_among(&client, &ids, None, &stop),
            Err(NoLane::Full {
                by_others: false,
                ..
            })
        ));

        // The second's route goes down too: the routes are the answer.
        other_post_route.set_targets(vec![0]);
        assert!(matches!(
            acquire_among(&client, &ids, None, &stop),
            Err(NoLane::RouteDown)
        ));
        drop(own);
        assert!(matches!(
            acquire_among(&client, &ids, None, &stop),
            Err(NoLane::RouteDown)
        ));

        // The second's leg comes back for its probe, which holds its permit:
        // the probing route counts as down.
        other_post_route.set_targets(vec![1]);
        let probe = pool
            .hold_route_probe_for_test(ServerId(1), RouteRole::Post)
            .unwrap();
        assert!(matches!(
            acquire_among(&client, &ids, None, &stop),
            Err(NoLane::RouteDown)
        ));
        drop(probe);
        post_route.set_targets(vec![1]);
    }
}
