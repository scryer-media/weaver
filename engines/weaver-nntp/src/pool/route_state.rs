// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The network routes a server's connections take. Every server has a
// download route; one with a posting route set has a second, with its own
// legs, line, probes and availability. A server without one posts on its
// download route: both roles read the same state.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio_util::sync::CancellationToken;
use weaver_tunnel::pipe::NntpDirection;

use crate::address_plan::AddressPlanSnapshot;
use crate::route_dialer::RouteDialer;
use crate::route_line::RouteLine;
use crate::socket_budget::SocketBudget;

// Which of a server's routes a connection takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RouteRole {
    // Article downloads, probes and everything else the pool dials.
    Download,
    // Posting lanes. The download route when the server has no posting
    // route.
    Post,
}

// Whether a route takes connections now, as a lane waiting on it sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RouteStatus {
    // A leg of the route takes connections. A route without legs always is.
    Up,
    // No leg of the route takes a connection while it cools.
    Down,
    // The route's own probe is dialling a leg that came back from a
    // cooldown, and holds every connection the route's legs take: nothing
    // is known to carry until it answers.
    Probing,
}

// One route of one server.
pub(crate) struct RouteState {
    pub(crate) dialer: Arc<RouteDialer>,
    // The lanes waiting for room on the route while it is full.
    pub(crate) line: Arc<RouteLine>,
    // The route's sockets, held to its legs' targets when it has legs.
    pub(crate) sockets: Arc<SocketBudget>,
    // How many of the route's own probes are under way, from before each
    // takes its permit until after it has given its socket back.
    probes: Arc<AtomicUsize>,
}

// One probe of a route counted as under way until this drops.
pub(crate) struct ProbeUnderWay {
    probes: Arc<AtomicUsize>,
}

impl Drop for ProbeUnderWay {
    fn drop(&mut self) {
        self.probes.fetch_sub(1, Ordering::AcqRel);
    }
}

impl RouteState {
    // `sockets` follows the route's leg targets as they change, until
    // `shutdown`; a route without legs holds it to `max_connections`.
    pub(crate) fn new(
        dialer: Arc<RouteDialer>,
        sockets: Arc<SocketBudget>,
        max_connections: usize,
        shutdown: &CancellationToken,
    ) -> Self {
        if let Some(mut targets) = dialer.inner.leg_targets() {
            sockets.configure_legs(&targets.borrow_and_update());
            let watched = Arc::clone(&sockets);
            let mut changed_sockets = sockets.subscribe();
            let stopped = shutdown.clone();
            dialer.runtime.spawn(async move {
                loop {
                    tokio::select! {
                        _ = stopped.cancelled() => break,
                        changed = targets.changed() => if changed.is_err() { break; },
                        changed = changed_sockets.changed() => if changed.is_err() { break; },
                    }
                    let current = targets.borrow_and_update().clone();
                    watched.configure_legs(&current);
                }
            });
        } else {
            sockets.configure(max_connections);
        }
        Self {
            line: RouteLine::new(Arc::clone(&dialer)),
            dialer,
            sockets,
            probes: Arc::new(AtomicUsize::new(0)),
        }
    }

    // Whether any leg of the route takes connections now. A route without
    // legs always does.
    pub(crate) fn available(&self) -> bool {
        self.dialer
            .inner
            .leg_targets()
            .is_none_or(|targets| targets.borrow().iter().any(|target| *target > 0))
    }

    // A probe of the route begins: counted until the guard drops.
    pub(crate) fn probe_under_way(&self) -> ProbeUnderWay {
        self.probes.fetch_add(1, Ordering::AcqRel);
        ProbeUnderWay {
            probes: Arc::clone(&self.probes),
        }
    }

    // How many of the route's own probes are under way. One atomic load.
    pub(crate) fn probes_under_way(&self) -> usize {
        self.probes.load(Ordering::Acquire)
    }

    // The route as a lane waiting on it sees it: down while no leg takes a
    // connection; probing while the route's own probes take every
    // connection its legs do (a leg back from a cooldown takes one, for its
    // probe); up otherwise. A route without legs is always up. One read of
    // the leg targets and one atomic load.
    pub(crate) fn status(&self) -> RouteStatus {
        let Some(targets) = self.dialer.inner.leg_targets() else {
            return RouteStatus::Up;
        };
        let taken: usize = targets.borrow().iter().map(|&target| target as usize).sum();
        if taken == 0 {
            return RouteStatus::Down;
        }
        let probes = self.probes_under_way();
        if probes > 0 && taken <= probes {
            RouteStatus::Probing
        } else {
            RouteStatus::Up
        }
    }

    // The provider accepts new connections again: the route's dialer hears
    // it.
    pub(crate) fn over_limit_cleared(&self) {
        self.dialer.inner.over_limit_cleared();
    }

    // The address plan of the route's direct leg as it stands, if it has
    // one.
    pub(crate) fn address_plan_snapshot(&self) -> Option<AddressPlanSnapshot> {
        self.dialer.plan.as_ref().map(|plan| plan.snapshot())
    }

    // How many lanes wait on the route's line, as it changes.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn line_waiting(&self) -> tokio::sync::watch::Receiver<usize> {
        self.line.subscribe()
    }
}

// `route` as a posting route: the same route, its connections dialled as
// uploads.
pub(crate) fn upload_dialer(route: &Arc<RouteDialer>) -> Arc<RouteDialer> {
    if route.direction == NntpDirection::Upload {
        return Arc::clone(route);
    }
    Arc::new(RouteDialer {
        inner: Arc::clone(&route.inner),
        plan: route.plan.clone(),
        egress_controls: Arc::clone(&route.egress_controls),
        runtime: route.runtime.clone(),
        server: route.server,
        direction: NntpDirection::Upload,
    })
}

// A server's routes.
pub(crate) struct ServerRoutes {
    download: RouteState,
    post: Option<RouteState>,
    // The dialer posting connections dial with: the posting route's own,
    // or the download route's dialling uploads when there is none.
    post_dialer: Arc<RouteDialer>,
    // Whether the server may be posted to at all.
    posting_allowed: bool,
}

impl ServerRoutes {
    pub(crate) fn new(
        download: RouteState,
        post: Option<RouteState>,
        posting_allowed: bool,
    ) -> Self {
        let post_dialer = match &post {
            Some(post) => Arc::clone(&post.dialer),
            None => upload_dialer(&download.dialer),
        };
        Self {
            download,
            post,
            post_dialer,
            posting_allowed,
        }
    }

    pub(crate) fn posting_allowed(&self) -> bool {
        self.posting_allowed
    }

    // The dialer a posting connection dials with.
    pub(crate) fn post_dialer(&self) -> &Arc<RouteDialer> {
        &self.post_dialer
    }

    // The route `role` takes.
    pub(crate) fn get(&self, role: RouteRole) -> &RouteState {
        match role {
            RouteRole::Download => &self.download,
            RouteRole::Post => self.post.as_ref().unwrap_or(&self.download),
        }
    }

    // Each route once, with the role it is kept for.
    pub(crate) fn distinct(&self) -> impl Iterator<Item = (RouteRole, &RouteState)> {
        std::iter::once((RouteRole::Download, &self.download))
            .chain(self.post.as_ref().map(|post| (RouteRole::Post, post)))
    }
}
