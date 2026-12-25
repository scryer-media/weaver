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
            | Error::Bootstrap(bootstrap::Error::Route) => Self::RouteDown,
            Error::Link(error) => Self::link(error),
            Error::Datagram(error) => Self::datagram(error),
            Error::Storage(recovery::Error::Unreadable) => {
                Self::Blocked(Reason::UnreadableIdentity)
            }
            Error::Storage(recovery::Error::Random) => Self::Blocked(Reason::RandomUnavailable),
            // A record that cannot be built leaves the saved identity sound:
            // nothing here asks the operator to replace it.
            Error::Storage(
                recovery::Error::Key | recovery::Error::Record(_) | recovery::Error::Compress,
            ) => Self::Blocked(Reason::LocalRecord),
            Error::Storage(
                recovery::Error::Store(_)
                | recovery::Error::Page
                | recovery::Error::Clock
                | recovery::Error::Worker
                | recovery::Error::Restore
                | recovery::Error::Budget(_)
                | recovery::Error::Directory(_),
            ) => Self::Blocked(Reason::Storage),
            Error::Bootstrap(bootstrap::Error::NoSources) => Self::Blocked(Reason::NeedsSources),
            Error::Bootstrap(bootstrap::Error::InvalidManifest) => {
                Self::Blocked(Reason::InvalidSources)
            }
            Error::Bootstrap(bootstrap::Error::Failed(_)) => Self::Blocked(Reason::BootstrapFailed),
            Error::Relay(crate::relay::Error::Route) => Self::Blocked(Reason::NoTransport),
            Error::Random => Self::Blocked(Reason::RandomUnavailable),
            Error::Settings
            | Error::Budget(_)
            | Error::Bootstrap(bootstrap::Error::Budget(_) | bootstrap::Error::Worker(_))
            | Error::Directory(_)
            | Error::Tunnels(_)
            | Error::Reachability(_)
            | Error::Relay(
                crate::relay::Error::Limits
                | crate::relay::Error::Full
                | crate::relay::Error::Peer
                | crate::relay::Error::Invalid
                | crate::relay::Error::Duplicate
                | crate::relay::Error::Stopped
                | crate::relay::Error::Budget(_)
                | crate::relay::Error::Link(_)
                | crate::relay::Error::Transit(_),
            )
            | Error::Unknown
            | Error::Clock => Self::Degraded,
        }
    }

    fn link(error: &tcp::Error) -> Self {
        match error {
            tcp::Error::Route(fault) => Self::route(*fault),
            tcp::Error::Limits
            | tcp::Error::Address
            | tcp::Error::Signature
            | tcp::Error::Identity
            | tcp::Error::Network
            | tcp::Error::Date
            | tcp::Error::Replay
            | tcp::Error::EarlyData
            | tcp::Error::Busy
            | tcp::Error::Worker
            | tcp::Error::Closed
            | tcp::Error::Expired
            | tcp::Error::Io(_)
            | tcp::Error::Budget(_)
            | tcp::Error::Handshake(_)
            | tcp::Error::Frame(_) => Self::Degraded,
        }
    }

    fn datagram(error: &crate::udp::Error) -> Self {
        use crate::udp::Error;
        match error {
            Error::Route(fault) => Self::route(*fault),
            Error::Socket
            | Error::Send
            | Error::Address
            | Error::Endpoint(_)
            | Error::Packet
            | Error::Full
            | Error::Handshake
            | Error::Negotiation(_)
            | Error::Data(_)
            | Error::Closed(_)
            | Error::Expired
            | Error::Idle
            | Error::Replaced
            | Error::Worker
            | Error::Shutdown
            | Error::Budget(_) => Self::Degraded,
        }
    }

    /// Only a route that is gone is the route down; one socket the route
    /// refused leaves the router degraded.
    fn route(fault: crate::RouteFault) -> Self {
        use crate::RouteFault;
        match fault {
            RouteFault::Down => Self::RouteDown,
            RouteFault::Refused
            | RouteFault::Ledger
            | RouteFault::Capacity
            | RouteFault::NoPath
            | RouteFault::Egress
            | RouteFault::Proxy
            | RouteFault::ProxyRefused
            | RouteFault::PeerRefused
            | RouteFault::PeerUnreachable
            | RouteFault::TimedOut
            | RouteFault::InUse
            | RouteFault::Inbound
            | RouteFault::Unbound => Self::Degraded,
        }
    }
}

#[derive(Clone)]
pub struct Diagnostics {
    /// The route generation these counts belong to. Every count below
    /// starts from zero in a new generation.
    pub generation: crate::Generation,
    pub state: State,
    /// Effective startup resources and the most recently applied rates.
    pub settings: Settings,
    /// A saved-route listener with a current authenticated reachability test.
    pub inbound: bool,
    /// No inbound transport requested. A relay awaiting a peer test is
    /// neither verified inbound nor configured for outbound-only use.
    pub outbound_only: bool,
    pub known_routers: usize,
    /// The known routers published within the age the network treats
    /// as current.
    pub current_routers: usize,
    /// Known floodfills, and those among `current_routers`.
    pub floodfills: usize,
    pub current_floodfills: usize,
    /// The oldest publication dates, in Unix milliseconds, that hop
    /// selection and floodfill lookups draw from. Zero before the first
    /// window is set.
    pub hop_cutoff_ms: u64,
    pub floodfill_cutoff_ms: u64,
    pub tcp_links: usize,
    pub udp_links: usize,
    pub sent_bytes: u64,
    pub accepted_bytes: u64,
    pub discarded_bytes: u64,
    /// Retransmissions prepared for UDP output, including handshakes.
    pub udp_resends: u64,
    pub udp_resend_bytes: u64,
    /// The handshake retransmissions among them.
    pub udp_handshake_resends: u64,
    pub udp_handshake_resend_bytes: u64,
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
    /// The unclassified discards, by reason.
    pub discards: metrics::Discards,
    pub memory: budget::Snapshot,
    pub builds: tunnels::Snapshot,
    /// Hops that refused a build, by the class of their refusal.
    pub build_refusals: metrics::BuildRefusals,
    /// Refusals that sent a hop on leave or lengthened its leave.
    pub leaves_started: u64,
    /// Hops left out of selection now for a refusal.
    pub on_leave: usize,
    pub lease_sets: metrics::LeaseSets,
    pub stream_events: metrics::StreamEvents,
    /// The sum of `drops`.
    pub dropped_messages: u64,
    pub drops: metrics::Drops,
    /// Partial inbound messages that expired, by first fragment and tunnel index.
    pub fragment_expiries: metrics::FragmentExpiries,
    /// SSU2 messages dropped before they were whole, and fragments dropped
    /// before they were acknowledged, by reason.
    pub ssu2_discards: metrics::Ssu2Discards,
    pub bootstrap: BootstrapTotals,
    pub source_issues: Arc<[SourceIssue]>,
    pub seed_passes: SeedPasses,
    pub addresses: AddressEvents,
    pub transports: Transports,
    pub maintenance_wakeups: u64,
    /// Path selections that could not supply a complete set of eligible hops.
    pub selection_misses: u64,
    /// The host interface that limits each family's datagrams (IPv4 then
    /// IPv6), on a valid route that leaves through the host's own
    /// interfaces. A host detail: no metric or status field carries it.
    pub interfaces: [Option<String>; 2],
}

// By hand so interface names are never written: each one shows only as
// present or absent. Destructured so a new field is not missed.
impl std::fmt::Debug for Diagnostics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            generation,
            state,
            settings,
            inbound,
            outbound_only,
            known_routers,
            current_routers,
            floodfills,
            current_floodfills,
            hop_cutoff_ms,
            floodfill_cutoff_ms,
            tcp_links,
            udp_links,
            sent_bytes,
            accepted_bytes,
            discarded_bytes,
            udp_resends,
            udp_resend_bytes,
            udp_handshake_resends,
            udp_handshake_resend_bytes,
            stream_resend_bytes,
            tcp_framing_bytes,
            udp_framing_bytes,
            relayed_tunnels,
            relay,
            streams,
            address_directory,
            tunnel_builds,
            direct_directory,
            transit,
            upkeep,
            unclassified,
            discards,
            memory,
            builds,
            build_refusals,
            leaves_started,
            on_leave,
            lease_sets,
            stream_events,
            dropped_messages,
            drops,
            fragment_expiries,
            ssu2_discards,
            bootstrap,
            source_issues,
            seed_passes,
            addresses,
            transports,
            maintenance_wakeups,
            selection_misses,
            interfaces,
        } = self;
        f.debug_struct("Diagnostics")
            .field("generation", generation)
            .field("state", state)
            .field("settings", settings)
            .field("inbound", inbound)
            .field("outbound_only", outbound_only)
            .field("known_routers", known_routers)
            .field("current_routers", current_routers)
            .field("floodfills", floodfills)
            .field("current_floodfills", current_floodfills)
            .field("hop_cutoff_ms", hop_cutoff_ms)
            .field("floodfill_cutoff_ms", floodfill_cutoff_ms)
            .field("tcp_links", tcp_links)
            .field("udp_links", udp_links)
            .field("sent_bytes", sent_bytes)
            .field("accepted_bytes", accepted_bytes)
            .field("discarded_bytes", discarded_bytes)
            .field("udp_resends", udp_resends)
            .field("udp_resend_bytes", udp_resend_bytes)
            .field("udp_handshake_resends", udp_handshake_resends)
            .field("udp_handshake_resend_bytes", udp_handshake_resend_bytes)
            .field("stream_resend_bytes", stream_resend_bytes)
            .field("tcp_framing_bytes", tcp_framing_bytes)
            .field("udp_framing_bytes", udp_framing_bytes)
            .field("relayed_tunnels", relayed_tunnels)
            .field("relay", relay)
            .field("streams", streams)
            .field("address_directory", address_directory)
            .field("tunnel_builds", tunnel_builds)
            .field("direct_directory", direct_directory)
            .field("transit", transit)
            .field("upkeep", upkeep)
            .field("unclassified", unclassified)
            .field("discards", discards)
            .field("memory", memory)
            .field("builds", builds)
            .field("build_refusals", build_refusals)
            .field("leaves_started", leaves_started)
            .field("on_leave", on_leave)
            .field("lease_sets", lease_sets)
            .field("stream_events", stream_events)
            .field("dropped_messages", dropped_messages)
            .field("drops", drops)
            .field("fragment_expiries", fragment_expiries)
            .field("ssu2_discards", ssu2_discards)
            .field("bootstrap", bootstrap)
            .field("source_issues", source_issues)
            .field("seed_passes", seed_passes)
            .field("addresses", addresses)
            .field("transports", transports)
            .field("maintenance_wakeups", maintenance_wakeups)
            .field("selection_misses", selection_misses)
            .field("interfaces", &interfaces.each_ref().map(Option::is_some))
            .finish()
    }
}

impl Active<'_> {
    /// Call after servicing due timers. A different address's tunnels
    /// cannot make this owner ready.
    pub fn diagnostics(&self, owner: Owner) -> Diagnostics {
        let links = &self.tcp.shared.metrics;
        let valid = check(&self.caps, self.generation).is_ok();
        let tcp_links = if valid { links.tcp.count() } else { 0 };
        let udp_links = if valid { links.udp.count() } else { 0 };
        let builds = self.tunnels.snapshot();
        let drops = self.tunnels.drops();
        let (udp_handshake_resends, udp_handshake_resend_bytes) = links.handshake_resends();
        let state = if !valid {
            State::RouteDown
        } else if self.relay.draining() {
            State::Stopping
        } else if let Some(reason) = self.progress.blocked {
            State::Blocked(reason)
        } else if !self.directory.has_current_direct_floodfill()
            || (self.current() < MIN_KNOWN && !self.retry.complete)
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
        let interfaces = if valid {
            let caps = self.caps.borrow();
            [crate::Family::V4, crate::Family::V6]
                .map(|family| caps.family(family).and_then(|f| f.interface.clone()))
        } else {
            [None, None]
        };
        Diagnostics {
            generation: self.generation,
            state,
            settings: self.owner.settings.unwrap_or_default(),
            inbound: valid && self.reachable && self.listener.is_some() && !self.relay.draining(),
            outbound_only: self.tier.is_none(),
            known_routers: self.known(),
            current_routers: self.current(),
            floodfills: self.directory.floodfills(),
            current_floodfills: self.directory.current_floodfills(),
            hop_cutoff_ms: self.directory.hop_cutoff(),
            floodfill_cutoff_ms: self.directory.floodfill_cutoff(),
            tcp_links,
            udp_links,
            sent_bytes: self.tcp.sent_bytes(),
            accepted_bytes: self.tcp.accepted_bytes(),
            discarded_bytes: links.discarded(),
            udp_resends: links.resends(),
            udp_resend_bytes: links.resend_bytes(),
            udp_handshake_resends,
            udp_handshake_resend_bytes,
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
            discards: links
                .unclassified
                .discards()
                .merged(&self.counts.unclassified.discards()),
            memory: self.owner.budget.snapshot(),
            builds,
            build_refusals: self.progress.refusals,
            leaves_started: self.progress.leaves,
            on_leave: self.directory.on_leave(),
            lease_sets: self.counts.lease_sets(),
            stream_events: self.counts.stream_events(),
            dropped_messages: drops.total(),
            drops,
            fragment_expiries: self.tunnels.fragment_expiries(),
            ssu2_discards: self
                .tcp
                .shared
                .udp_fragments
                .get()
                .map(crate::udp::Fragments::discards)
                .unwrap_or_default(),
            bootstrap: self.progress.seeds,
            source_issues: self.progress.issues.clone(),
            seed_passes: self.progress.passes.clone(),
            addresses: self.progress.addresses,
            transports: Transports {
                ntcp2: valid && self.listener.is_some(),
                ssu2: false,
            },
            maintenance_wakeups: self.progress.wakeups,
            selection_misses: self.progress.selection_misses,
            interfaces,
        }
    }
}
