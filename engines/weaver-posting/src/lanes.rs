// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where a posting job's lanes come from: a lane, or why there is none.

use weaver_nntp::BlockingPostLane;
use weaver_nntp::NntpClient;
use weaver_nntp::PostDisposition;
use weaver_nntp::client::BlockingBodyLaneAcquireError;
use weaver_nntp::error::NntpError;
use weaver_nntp::pool::{RouteRole, ServerId};
use weaver_nntp::route_line::{RouteTurn, held_until_routed};

// Why no lane came.
#[derive(Debug)]
pub enum NoLane {
    // None now, for a reason that clears by itself: every connection is in
    // use, the server is held off or recovering.
    Busy,
    // The pool's choice of server was busy for a moment: ask again at once.
    Contended,
    // The server will not post for this job: the job stops.
    Stop {
        disposition: PostDisposition,
        message: String,
    },
}

pub trait PostingLanes: Sync {
    // A posting lane. A full posting route is waited on in its line, and
    // the dial is made once the route has room.
    fn acquire(&self) -> Result<BlockingPostLane, NoLane>;

    // After a post failed for want of room, wait in the posting route's
    // line for it. False when the failure names nothing that rings.
    fn wait_for_room(&self, error: &NntpError) -> bool;

    // A lane the job is done with, its connection in step.
    fn give_back(&self, lane: BlockingPostLane) {
        lane.quit();
    }

    // A lane whose connection is lost or not to be used again.
    fn discard(&self, lane: BlockingPostLane) {
        drop(lane);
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
}

impl PostingLanes for PoolLanes<'_> {
    fn acquire(&self) -> Result<BlockingPostLane, NoLane> {
        // The route's demand is kept while the lane waits in its line, so
        // the lane presses on the route until its next dial.
        let mut route_demand = Vec::new();
        let mut turn: Option<RouteTurn> = None;
        loop {
            // A turn from the line is given up once the route hands the dial
            // its socket; one refused again comes back to keep its place.
            let (dialled, kept) = held_until_routed(turn.take(), || {
                self.client
                    .acquire_blocking_post_lane(self.server, &mut route_demand)
            });
            turn = kept;
            let error = match dialled {
                Ok(lane) => return Ok(lane),
                Err(BlockingBodyLaneAcquireError::RouteCapacity(error)) => error,
                Err(BlockingBodyLaneAcquireError::CredentialsRefused { error, .. }) => {
                    return Err(NoLane::Stop {
                        disposition: PostDisposition::WaitForCredentials,
                        message: error.to_string(),
                    });
                }
                Err(BlockingBodyLaneAcquireError::Other(NntpError::TlsRequired)) => {
                    return Err(NoLane::Stop {
                        disposition: PostDisposition::ServerConfiguration,
                        message: NntpError::TlsRequired.to_string(),
                    });
                }
                Err(BlockingBodyLaneAcquireError::SelectionContended) => {
                    return Err(NoLane::Contended);
                }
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
            match turn
                .as_ref()
                .map(|turn| turn.wait_blocking(std::future::pending::<()>()))
            {
                Some(Ok(true)) => {}
                _ => return Err(NoLane::Busy),
            }
        }
    }

    fn wait_for_room(&self, error: &NntpError) -> bool {
        let Some(turn) =
            self.client
                .pool()
                .join_route_line(self.server, RouteRole::Post, error, false)
        else {
            return false;
        };
        matches!(turn.wait_blocking(std::future::pending::<()>()), Ok(true))
    }
}
