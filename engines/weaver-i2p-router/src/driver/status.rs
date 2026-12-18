// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One redacted view per generation. No address, endpoint, key, error
//! string, per-peer label or source identifier crosses this boundary.
use super::*;
use crate::tunnels::{self, Owner};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    Off,
    Idle,
    Bootstrapping,
    Connecting,
    Building,
    Ready,
    Degraded,
    RouteDown,
    Blocked(Reason),
    Stopping,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct Demand {
    pub downloading: usize,
    pub seeding: usize,
    pub outstanding_stops: usize,
}
impl Demand {
    pub fn active(self) -> bool {
        self.downloading != 0 || self.seeding != 0 || self.outstanding_stops != 0
    }
}

impl State {
    /// Before a generation is started. A pending stop keeps the router
    /// alive even if the last transfer has left the queue.
    pub fn requested(enabled: bool, demand: Demand, relay: bool) -> Self {
        if !enabled {
            Self::Off
        } else if demand.active() || relay {
            Self::Connecting
        } else {
            Self::Idle
        }
    }

    pub fn failure(error: &Error) -> Self {
        match error {
            Error::Route
            | Error::Storage(recovery::Error::Route | recovery::Error::Stale)
            | Error::Link(tcp::Error::Route)
            | Error::Bootstrap(bootstrap::Error::Route)
            | Error::Datagram(crate::udp::Error::Route) => Self::RouteDown,
            Error::Storage(recovery::Error::Unreadable) => {
                Self::Blocked(Reason::UnreadableIdentity)
            }
            Error::Storage(_) => Self::Blocked(Reason::Storage),
            Error::Bootstrap(bootstrap::Error::NoSources) => Self::Blocked(Reason::NeedsSources),
            Error::Bootstrap(bootstrap::Error::InvalidManifest) => {
                Self::Blocked(Reason::InvalidSources)
            }
            Error::Bootstrap(bootstrap::Error::Failed(_)) => Self::Blocked(Reason::BootstrapFailed),
            Error::Relay(crate::relay::Error::Route) => Self::Blocked(Reason::NoTransport),
            _ => Self::Degraded,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Diagnostics {
    pub state: State,
    /// A saved-route listener with a current authenticated reachability test.
    pub inbound: bool,
    pub known_routers: usize,
    pub tcp_links: usize,
    pub udp_links: usize,
    pub sent_bytes: u64,
    pub accepted_bytes: u64,
    pub discarded_bytes: u64,
    /// Retransmissions prepared for UDP output, including handshakes.
    pub udp_resends: u64,
    pub udp_resend_bytes: u64,
    /// Repeated streaming Data payloads before address wrapping.
    pub stream_resend_bytes: u64,
    /// Transport envelope added when sealing data frames, before writing.
    pub tcp_framing_bytes: u64,
    pub udp_framing_bytes: u64,
    pub relayed_tunnels: usize,
    /// Logical transit counters before link framing. Never add these
    /// bytes to the wire totals above.
    pub relay: crate::relay::Counters,
    pub streams: MessageBytes,
    pub address_directory: MessageBytes,
    pub tunnel_builds: MessageBytes,
    pub direct_directory: MessageBytes,
    pub transit: MessageBytes,
    pub upkeep: MessageBytes,
    pub unclassified: MessageBytes,
    pub memory: budget::Snapshot,
    pub builds: tunnels::Snapshot,
    pub dropped_messages: u64,
    pub bootstrap: BootstrapTotals,
    pub source_issues: Arc<[SourceIssue]>,
    pub maintenance_wakeups: u64,
}

impl Active<'_> {
    /// The owner waits on this deadline alongside sockets, address queues
    /// and the capability watch. There is no short polling interval.
    pub fn next_maintenance(&self) -> Option<Instant> {
        self.maintenance_deadline(true)
    }
    pub(super) fn maintenance_deadline(&self, include_save: bool) -> Option<Instant> {
        if check(&self.caps, self.generation).is_err() || self.relay.stopped() {
            return None;
        }
        [
            self.tunnels.next_expiry(),
            self.relay.next_deadline(),
            (!self.relay.draining()).then_some(self.retry.at).flatten(),
            include_save.then(|| self.run.next_save()),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Called on a due timer. A failed source is retried by seed() only
    /// after the backoff, using the caller's trusted signer list.
    pub async fn maintain(&mut self, env: &mut impl Env, signers: &[Signer]) -> Result<()> {
        check(&self.caps, self.generation)?;
        let now = env.now();
        if self.next_maintenance().is_none_or(|t| t > now) {
            return Ok(());
        }
        self.progress.wakeups = self.progress.wakeups.saturating_add(1);
        self.tunnels.expire(now);
        self.relay.tick(&mut self.tunnels, now);
        self.save_due(env).await?;
        if self.relay.draining() {
            return Ok(());
        }
        if self.retry.at.is_some_and(|at| at <= now) {
            self.retry.at = None;
            self.seed(env, signers).await?;
        }
        if self.relay.publication_due(now) {
            self.publish_due(env).await?;
        }
        Ok(())
    }

    /// Call after servicing due timers. A different address's tunnels
    /// cannot make this owner ready.
    pub fn diagnostics(&self, owner: Owner) -> Diagnostics {
        let links = &self.tcp.shared.metrics;
        let valid = check(&self.caps, self.generation).is_ok();
        let tcp_links = if valid { links.tcp.count() } else { 0 };
        let udp_links = if valid { links.udp.count() } else { 0 };
        let builds = self.tunnels.snapshot();
        let state = if !valid {
            State::RouteDown
        } else if self.relay.draining() {
            State::Stopping
        } else if let Some(reason) = self.progress.blocked {
            State::Blocked(reason)
        } else if !self.directory.has_direct_floodfill()
            || (self.known() < MIN_KNOWN && !self.retry.complete)
        {
            State::Bootstrapping
        } else if tcp_links + udp_links == 0 {
            State::Connecting
        } else if self.tunnels.ready(owner) {
            State::Ready
        } else if builds.consecutive_failures >= 3 {
            State::Degraded
        } else {
            State::Building
        };
        let (tcp_framing_bytes, udp_framing_bytes) = links.framing();
        Diagnostics {
            state,
            inbound: valid && self.reachable && self.listener.is_some() && !self.relay.draining(),
            known_routers: self.known(),
            tcp_links,
            udp_links,
            sent_bytes: self.tcp.sent_bytes(),
            accepted_bytes: self.tcp.accepted_bytes(),
            discarded_bytes: links.discarded(),
            udp_resends: links.resends(),
            udp_resend_bytes: links.resend_bytes(),
            stream_resend_bytes: self.counts.stream_resend_bytes(),
            tcp_framing_bytes,
            udp_framing_bytes,
            relayed_tunnels: if valid { self.relay.active() } else { 0 },
            relay: self.relay.counters(),
            streams: self.counts.streams.read(),
            address_directory: self.counts.directory.read(),
            tunnel_builds: self.tunnels.upkeep.read(),
            direct_directory: links.direct_directory.read(),
            transit: links.transit.read(),
            upkeep: self.tunnels.maintenance.read(),
            unclassified: {
                let mut bytes = links.unclassified.read();
                bytes.discarded += self.counts.unclassified.read().discarded;
                bytes
            },
            memory: self.owner.budget.snapshot(),
            builds,
            dropped_messages: self.tunnels.dropped_messages(),
            bootstrap: self.progress.seeds,
            source_issues: self.progress.issues.clone(),
            maintenance_wakeups: self.progress.wakeups,
        }
    }
}
