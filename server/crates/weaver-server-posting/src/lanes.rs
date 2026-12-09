// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting run's lanes: each server of the live client that may be posted
// to, in the pool's order, each through its own posting route. Whenever the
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
use weaver_posting::{NoLane, PoolLanes, PostingLanes, StopSignal};

use crate::service::{LiveJob, NntpSource, StopReason};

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

// One server the job posts to: the one the pool counts as the same across
// a rebuild (its stable id, host, port and account), and its connections.
struct Posting {
    server: ServerIdentity,
    connections: usize,
}

// The client lanes come from, and the servers of it the job posts to, in
// the pool's order.
struct Generation {
    client: Option<Arc<NntpClient>>,
    ids: Vec<ServerId>,
    posting: Vec<(ServerId, Posting)>,
}

impl Generation {
    fn of(client: Option<Arc<NntpClient>>) -> Self {
        let Some(found) = client.as_deref() else {
            return Self {
                client,
                ids: Vec::new(),
                posting: Vec::new(),
            };
        };
        let (ids, _) = posting_servers(found);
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
    current: RwLock<Arc<Generation>>,
    // A change was rung and the engine has not asked of it yet.
    rung: AtomicBool,
    ring: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl LiveLanes {
    // Lanes from `client`, the servers of it that may post, until the
    // settings in `source` call for others.
    pub(crate) fn new(source: NntpSource, client: Arc<NntpClient>, live: Arc<LiveJob>) -> Self {
        Self {
            source,
            live,
            current: RwLock::new(Arc::new(Generation::of(Some(client)))),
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
fn acquire_among(
    client: &NntpClient,
    ids: &[ServerId],
    only: Option<&[ServerId]>,
    stop: &StopSignal,
) -> Result<BlockingPostLane, NoLane> {
    let mut refused = None;
    let mut waiting = None;
    for &id in ids {
        if only.is_some_and(|only| !only.contains(&id)) {
            continue;
        }
        match PoolLanes::new(client, id).acquire(stop) {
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

impl PostingLanes for LiveLanes {
    // A lane from the first server that has one now. One that refuses the
    // job is passed over while another may still post; the job stops on a
    // refusal only when every server refused it.
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        self.acquire_among(None, stop)
    }

    fn servers(&self) -> Vec<ServerId> {
        self.generation().ids.clone()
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

    // The client in force, from here on. With no server left that may be
    // posted to, the run stops, and the job waits as any job does when no
    // server may post.
    fn switch(&self) -> Vec<Option<ServerId>> {
        let next = Generation::of((self.source)());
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
