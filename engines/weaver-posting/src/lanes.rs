// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where a posting job's lanes come from: a lane, or why there is none.

use std::sync::Arc;

use weaver_nntp::BlockingPostLane;
use weaver_nntp::NntpClient;
use weaver_nntp::PostDisposition;
use weaver_nntp::client::BlockingBodyLaneAcquireError;
use weaver_nntp::error::NntpError;
use weaver_nntp::pool::{RouteRole, RouteStatus, ServerId};
use weaver_nntp::route_line::{RouteTurn, held_until_routed};
use weaver_nntp::transfer::StableServerId;

use crate::cancel::StopSignal;
use crate::driver::{PostStage, TryFault};

// Why no lane came.
#[derive(Debug)]
pub enum NoLane {
    // None now, for a reason that clears by itself: the server says it is
    // over its limit, or its route has no room.
    Busy,
    // The server is held off or recovering in the pool after errors: it
    // backs off, and that clears by itself.
    HeldOff,
    // Every connection permit of `servers` is held. `recalled` when an idle
    // download lane holding one was asked to close for this lane; else every
    // permit is held by work in flight. Either way a permit's return on one
    // of `servers` ends the wait (`PostingLanes::wait_for_lane`).
    // `by_others` when a permit is held by work other than the job's own
    // posting lanes and its posting route's probe: only then is the wait
    // reported as connections all taken.
    Full {
        recalled: bool,
        by_others: bool,
        servers: Vec<ServerId>,
    },
    // The pool's choice of server was busy for a moment: ask again at once.
    Contended,
    // The job stopped while the lane waited.
    Ended,
    // The posting route has no leg up, or its own probe holds every
    // connection its legs take: wait for a leg that carries.
    RouteDown,
    // `server` will not post for this job: it refuses its account or login,
    // or does not allow posting. The job sets it aside for a quiet time and
    // tries it once more; refused again, it asks no more lanes of it in this
    // run, and is held once every server it may post to has been set aside
    // so. `reply` is what the server said, when it answered the dial's
    // greeting or login with the refusal.
    Stop {
        server: ServerId,
        disposition: PostDisposition,
        why: TryFault,
        reply: Option<StopReply>,
    },
    // `server` is out of the pool for now because it refused the pool's
    // login: no lane comes from it until its quiet time ends. Waited out as
    // `Busy` is, reported as a refusal.
    RefusalWait {
        server: ServerId,
    },
    // Dials to `servers` failed (no connection, or a refusal before the
    // login for want of room): each one's new lanes back off as after a
    // lost connection.
    DialFailed {
        servers: Vec<ServerId>,
    },
}

// What a server said when it refused a lane: the stage it answered at
// (`PostStage::Dial` for the greeting, `PostStage::Login` for the login) and
// its reply, with the lane's login hidden in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopReply {
    // The server's host.
    pub host: String,
    pub stage: PostStage,
    pub code: u16,
    pub text: String,
}

impl StopReply {
    fn of(host: String, refusal: weaver_nntp::blocking::SetupRefusal) -> Self {
        Self {
            host,
            stage: if refusal.login {
                PostStage::Login
            } else {
                PostStage::Dial
            },
            code: refusal.code,
            text: refusal.text,
        }
    }
}

pub trait PostingLanes: Sync {
    // A posting lane. A full posting route is waited on in its line, and
    // the dial is made once the route has room. The wait ends when `stop`
    // is set.
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane>;

    // The servers lanes come from, when the lanes name them. The job keeps
    // a redial backoff for each server, and asks `acquire_from` for a lane
    // from those not backing off. None named: a new lane waits while any
    // server the job posted to is backing off.
    fn servers(&self) -> Vec<ServerId> {
        Vec::new()
    }

    // The stable id of each of `servers` the lanes know, by its `ServerId`:
    // what a saved check is routed by before a lane on its server opens.
    fn stable_ids(&self) -> Vec<(ServerId, StableServerId)> {
        Vec::new()
    }

    // `acquire`, from one of `servers`: some of `Self::servers`, at least
    // one.
    fn acquire_from(
        &self,
        servers: &[ServerId],
        stop: &StopSignal,
    ) -> Result<BlockingPostLane, NoLane> {
        let _ = servers;
        self.acquire(stop)
    }

    // After `acquire` answered `RouteDown`: wait until a posting route has a
    // leg that carries again (up, and not only its own probe's), or until
    // `stop` is set. False when there is nothing to wait on.
    fn wait_route_up(&self, stop: &StopSignal) -> bool {
        let _ = stop;
        false
    }

    // After `acquire` answered `Full`: wait until a connection permit of
    // one of its `servers` is back, or until `stop` is set. False when there
    // is nothing to wait on.
    fn wait_for_lane(&self, servers: &[ServerId], stop: &StopSignal) -> bool {
        let _ = (servers, stop);
        false
    }

    // After a post failed for want of room, wait in the posting route's
    // line for it, or until `stop` is set. False when the failure names
    // nothing that rings, or the job stopped.
    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool;

    // A lane the job is done with, its connection in step.
    fn give_back(&self, lane: BlockingPostLane) {
        lane.quit();
    }

    // A lane whose connection is lost or not to be used again.
    fn discard(&self, lane: BlockingPostLane) {
        drop(lane);
    }

    // Ring `wake` each time the settings the lanes come from may have
    // changed, until the run ends. Lanes whose settings never change ring
    // nothing.
    fn on_change(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        let _ = wake;
    }

    // Whether a change was rung since this was last asked. One look, with
    // nothing else done.
    fn changed(&self) -> bool {
        false
    }

    // After `changed`: whether the settings in force now call for new
    // lanes. True starts a switch: the job hands out no new article or
    // check, lets those in flight finish and be booked, saves, gives every
    // lane back, and then calls `switch`. Asked with the job's lock held:
    // it reads the settings and waits on nothing of the job's.
    fn switch_due(&self) -> bool {
        false
    }

    // Whether a lane opened since the last `switch` still comes from the
    // settings in force. False rings the change, and the lane goes back
    // unused. Asked with the job's lock held, as `switch_due` is.
    fn in_force(&self) -> bool {
        true
    }

    // With no lane held and none being opened: take the settings in force
    // now, for every lane opened after. Returns, indexed by each server's
    // `ServerId` before, its `ServerId` now, when lanes still come from it.
    fn switch(&self) -> Vec<Option<ServerId>> {
        Vec::new()
    }
}

// Lanes from one server of a client's pool, on that server's posting route.
pub struct PoolLanes<'a> {
    client: &'a NntpClient,
    server: ServerId,
}

impl<'a> PoolLanes<'a> {
    pub fn new(client: &'a NntpClient, server: ServerId) -> Self {
        Self { client, server }
    }

    // The server's host, as configured.
    fn host(&self) -> String {
        self.client
            .pool()
            .server_configs()
            .get(self.server.0)
            .map(|config| config.host.clone())
            .unwrap_or_default()
    }
}

impl PostingLanes for PoolLanes<'_> {
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        // The route's demand is kept while the lane waits in its line, so
        // the lane presses on the route until its next dial.
        let mut route_demand = Vec::new();
        let mut turn: Option<RouteTurn> = None;
        loop {
            if stop.is_stopped() {
                return Err(NoLane::Ended);
            }
            // A turn from the line is given up once the route hands the dial
            // its socket; one refused again comes back to keep its place.
            // The reply a refused greeting or login carried, for the job's
            // report.
            let mut refused = None;
            let (dialled, kept) = held_until_routed(turn.take(), || {
                let (dialled, met) = weaver_nntp::blocking::with_setup_refusal(|| {
                    self.client
                        .acquire_blocking_post_lane(self.server, &mut route_demand)
                });
                refused = met;
                dialled
            });
            turn = kept;
            let error = match dialled {
                Ok(lane) => return Ok(lane),
                Err(BlockingBodyLaneAcquireError::RouteCapacity(error)) => error,
                Err(BlockingBodyLaneAcquireError::CredentialsRefused { error, .. }) => {
                    return Err(NoLane::Stop {
                        server: self.server,
                        disposition: PostDisposition::WaitForCredentials,
                        why: TryFault::Nntp(Arc::new(error)),
                        reply: refused.map(|refusal| StopReply::of(self.host(), refusal)),
                    });
                }
                Err(BlockingBodyLaneAcquireError::Other(NntpError::PostingNotPermitted)) => {
                    return Err(NoLane::Stop {
                        server: self.server,
                        disposition: PostDisposition::ServerRefusesPosting,
                        why: TryFault::Nntp(Arc::new(NntpError::PostingNotPermitted)),
                        reply: None,
                    });
                }
                Err(BlockingBodyLaneAcquireError::Other(NntpError::TlsRequired)) => {
                    return Err(NoLane::Stop {
                        server: self.server,
                        disposition: PostDisposition::ServerConfiguration,
                        why: TryFault::Nntp(Arc::new(NntpError::TlsRequired)),
                        reply: refused.map(|refusal| StopReply::of(self.host(), refusal)),
                    });
                }
                Err(BlockingBodyLaneAcquireError::SelectionContended) => {
                    return Err(NoLane::Contended);
                }
                // A route with no leg up takes no lane until one is back;
                // nor does one whose own probe holds every connection its
                // legs take, until the probe answers.
                Err(_)
                    if self
                        .client
                        .pool()
                        .route_status(self.server, RouteRole::Post)
                        != RouteStatus::Up =>
                {
                    return Err(NoLane::RouteDown);
                }
                // Every permit is held: an idle download lane gives its
                // permit up for this one, a busy one is waited for.
                Err(BlockingBodyLaneAcquireError::LocalCapacity) => {
                    let pool = self.client.pool();
                    let by_others = pool.permit_held_by_other_work(self.server);
                    return Err(NoLane::Full {
                        recalled: pool.recall_idle_download_lane(self.server),
                        by_others,
                        servers: vec![self.server],
                    });
                }
                // The dial failed: no connection, or the server turned it
                // away for want of room before the login.
                Err(
                    BlockingBodyLaneAcquireError::Other(_)
                    | BlockingBodyLaneAcquireError::ProviderCapacity(NntpError::TooManyConnections),
                ) => {
                    return Err(NoLane::DialFailed {
                        servers: vec![self.server],
                    });
                }
                // Out of the pool's health, or recovering, after it refused
                // the pool's login: that clears with its quiet time, and is
                // reported as the refusal it is.
                Err(
                    BlockingBodyLaneAcquireError::NoEligibleServer
                    | BlockingBodyLaneAcquireError::ServerRecovering,
                ) if self
                    .client
                    .pool()
                    .login_refusal_waits()
                    .contains(self.server.0) =>
                {
                    return Err(NoLane::RefusalWait {
                        server: self.server,
                    });
                }
                // Held off or recovering in the pool, or out of its health
                // after errors: the server backs off, and that clears by
                // itself.
                Err(
                    BlockingBodyLaneAcquireError::NoEligibleServer
                    | BlockingBodyLaneAcquireError::ServerRecovering,
                ) => return Err(NoLane::HeldOff),
                Err(_) => return Err(NoLane::Busy),
            };
            let joined = self.client.pool().join_route_line(
                self.server,
                RouteRole::Post,
                &error,
                turn.is_some(),
            );
            let Some(joined) = joined else {
                return Err(NoLane::Busy);
            };
            // Joined before the turn just given is let go, so a lane let go
            // and refused again keeps the head of the line.
            turn = Some(joined);
            match turn.as_ref().map(|turn| turn.wait_blocking(stop.stopped())) {
                Some(Ok(true)) => {}
                Some(Err(())) => return Err(NoLane::Ended),
                _ => return Err(NoLane::Busy),
            }
        }
    }

    fn servers(&self) -> Vec<ServerId> {
        vec![self.server]
    }

    fn stable_ids(&self) -> Vec<(ServerId, StableServerId)> {
        self.client
            .pool()
            .server_identities()
            .get(self.server.0)
            .map(|identity| (self.server, identity.stable_id))
            .into_iter()
            .collect()
    }

    fn wait_route_up(&self, stop: &StopSignal) -> bool {
        self.client
            .pool()
            .wait_route_up(&[self.server], RouteRole::Post, stop.stopped())
    }

    fn wait_for_lane(&self, servers: &[ServerId], stop: &StopSignal) -> bool {
        !stop.is_stopped()
            && self
                .client
                .pool()
                .wait_permit_returned(servers, stop.stopped())
    }

    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
        if stop.is_stopped() {
            return false;
        }
        let Some(turn) =
            self.client
                .pool()
                .join_route_line(self.server, RouteRole::Post, error, false)
        else {
            return false;
        };
        matches!(turn.wait_blocking(stop.stopped()), Ok(true))
    }
}
