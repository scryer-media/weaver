// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{ComplexObject, Enum, SimpleObject};
use weaver_i2p_router::{
    budget::Class,
    driver::{Diagnostics, IssueReason, Reason, State},
};

#[derive(Clone, Copy, Eq, PartialEq, Enum)]
#[graphql(name = "I2pState")]
enum I2pState {
    Off,
    Idle,
    Bootstrapping,
    Connecting,
    Building,
    Ready,
    Degraded,
    RouteDown,
    Blocked,
    Stopping,
}

#[derive(Clone, Copy, Eq, PartialEq, Enum)]
#[graphql(name = "I2pBlockedReason")]
enum I2pBlockedReason {
    NeedsSources,
    NeedsDns,
    InvalidSources,
    BootstrapFailed,
    UnreadableIdentity,
    NoTransport,
    Storage,
    RandomUnavailable,
    LocalRecord,
}

impl From<Reason> for I2pBlockedReason {
    fn from(reason: Reason) -> Self {
        match reason {
            Reason::NeedsSources => Self::NeedsSources,
            Reason::NeedsDns => Self::NeedsDns,
            Reason::InvalidSources => Self::InvalidSources,
            Reason::BootstrapFailed => Self::BootstrapFailed,
            Reason::UnreadableIdentity => Self::UnreadableIdentity,
            Reason::NoTransport => Self::NoTransport,
            Reason::Storage => Self::Storage,
            Reason::RandomUnavailable => Self::RandomUnavailable,
            Reason::LocalRecord => Self::LocalRecord,
        }
    }
}

#[derive(SimpleObject)]
#[graphql(name = "I2pRouterStatus")]
pub(super) struct I2pRouterStatus {
    state: I2pState,
    reason: Option<I2pBlockedReason>,
    supported: bool,
    /// True while the last change is still applying: the work after its
    /// save, or the route refresh it owes. A change that failed ends with
    /// `state` BLOCKED and its `reason`.
    change_pending: bool,
    outbound_only: Option<bool>,
    source_issues: Vec<I2pSourceIssue>,
    /// Absent when no router generation is running.
    counters: Option<I2pRouterCounters>,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pSourceIssue")]
struct I2pSourceIssue {
    /// One-based position in the accepted list.
    position: u8,
    reason: I2pSourceIssueReason,
}

#[derive(Clone, Copy, Eq, PartialEq, Enum)]
#[graphql(name = "I2pSourceIssueReason")]
enum I2pSourceIssueReason {
    UnknownSource,
    RouteDown,
    Name,
    NoSuchName,
    NoAddress,
    LookupTimedOut,
    NotValidated,
    AddressRefused,
    AddressFamily,
    Connect,
    Certificate,
    Status,
    Redirected,
    TooLarge,
    Read,
    Expired,
    Stale,
    WrongSigner,
    InvalidEnvelope,
    InvalidArchive,
    Limit,
    Empty,
    Duplicate,
}

impl From<IssueReason> for I2pSourceIssueReason {
    fn from(reason: IssueReason) -> Self {
        match reason {
            IssueReason::UnknownSource => Self::UnknownSource,
            IssueReason::RouteDown => Self::RouteDown,
            IssueReason::Name => Self::Name,
            IssueReason::NoSuchName => Self::NoSuchName,
            IssueReason::NoAddress => Self::NoAddress,
            IssueReason::LookupTimedOut => Self::LookupTimedOut,
            IssueReason::NotValidated => Self::NotValidated,
            IssueReason::AddressRefused => Self::AddressRefused,
            IssueReason::AddressFamily => Self::AddressFamily,
            IssueReason::Connect => Self::Connect,
            IssueReason::Certificate => Self::Certificate,
            IssueReason::Status => Self::Status,
            IssueReason::Redirected => Self::Redirected,
            IssueReason::TooLarge => Self::TooLarge,
            IssueReason::Read => Self::Read,
            IssueReason::Expired => Self::Expired,
            IssueReason::Stale => Self::Stale,
            IssueReason::WrongSigner => Self::WrongSigner,
            IssueReason::InvalidEnvelope => Self::InvalidEnvelope,
            IssueReason::InvalidArchive => Self::InvalidArchive,
            IssueReason::Limit => Self::Limit,
            IssueReason::Empty => Self::Empty,
            IssueReason::Duplicate => Self::Duplicate,
        }
    }
}

impl I2pRouterStatus {
    pub(super) fn new(
        (state, details): (State, Option<Diagnostics>),
        change_pending: bool,
        show_counts: bool,
        show_issues: bool,
    ) -> Self {
        let state_name = match state {
            State::Off => I2pState::Off,
            State::Idle => I2pState::Idle,
            State::Bootstrapping => I2pState::Bootstrapping,
            State::Connecting => I2pState::Connecting,
            State::Building => I2pState::Building,
            State::Ready => I2pState::Ready,
            State::Degraded => I2pState::Degraded,
            State::RouteDown => I2pState::RouteDown,
            State::Blocked(_) => I2pState::Blocked,
            State::Stopping => I2pState::Stopping,
        };
        let reason = if let State::Blocked(reason) = state {
            Some(reason.into())
        } else {
            None
        };
        Self {
            state: state_name,
            reason,
            supported: weaver_server_core::proxies::BUILT_IN_I2P_SUPPORTED,
            change_pending,
            outbound_only: details.as_ref().map(|d| d.outbound_only),
            source_issues: details
                .as_ref()
                .filter(|_| show_issues)
                .into_iter()
                .flat_map(|d| d.source_issues.iter())
                .map(|s| I2pSourceIssue {
                    position: s.position,
                    reason: s.reason.into(),
                })
                .collect(),
            counters: details.filter(|_| show_counts).map(Into::into),
        }
    }
}

#[derive(SimpleObject)]
#[graphql(name = "I2pRouterCounters", complex)]
struct I2pRouterCounters {
    memory_mib: u32,
    workers: u8,
    tcp_max_links: u16,
    udp_max_links: u16,
    max_destinations: u8,
    known_routers: u64,
    /// Known routers whose records are within the network's age limit.
    current_routers: u64,
    tcp_links: u64,
    udp_links: u64,
    sent_bytes: u64,
    accepted_bytes: u64,
    discarded_bytes: u64,
    udp_resends: u64,
    dropped_messages: u64,
    maintenance_wakeups: u64,
    relayed_tunnels: u64,
    relay_accepted: u64,
    relay_refused: u64,
    relay_dropped: u64,
    relay_received_bytes: u64,
    relay_sent_bytes: u64,
    streams_queued_bytes: u64,
    streams_received_bytes: u64,
    directory_queued_bytes: u64,
    directory_received_bytes: u64,
    build_queued_bytes: u64,
    build_received_bytes: u64,
    path_selection_misses: u64,
    builds_attempted: u64,
    builds_successful: u64,
    builds_timed_out: u64,
    builds_rejected: u64,
    build_errors: u64,
    consecutive_build_failures: u64,
    pending_builds: u64,
    inbound_tunnels: u64,
    outbound_tunnels: u64,
    bootstrap_successes: u64,
    bootstrap_failures: u64,
    source_failures: u64,
    routers_imported: u64,
    single_source_imports: u64,
    #[graphql(skip)]
    snapshot: weaver_i2p_router::budget::Snapshot,
}

#[derive(Clone, Copy, Eq, PartialEq, Enum)]
#[graphql(name = "I2pMemoryClass")]
enum I2pMemoryClass {
    Control,
    Links,
    Streams,
    Sessions,
    Reassembly,
    Directory,
    Relay,
}

impl From<Class> for I2pMemoryClass {
    fn from(class: Class) -> Self {
        match class {
            Class::Control => Self::Control,
            Class::Links => Self::Links,
            Class::Streams => Self::Streams,
            Class::Sessions => Self::Sessions,
            Class::Reassembly => Self::Reassembly,
            Class::Directory => Self::Directory,
            Class::Relay => Self::Relay,
        }
    }
}

#[derive(SimpleObject)]
#[graphql(name = "I2pMemoryUsage")]
struct I2pMemoryUsage {
    class: I2pMemoryClass,
    used_bytes: u64,
    limit_bytes: u64,
    high_water_bytes: u64,
    refusals: u64,
}

impl From<Diagnostics> for I2pRouterCounters {
    fn from(d: Diagnostics) -> Self {
        Self {
            memory_mib: d.settings.memory_mib,
            workers: d.settings.workers,
            tcp_max_links: d.settings.limits.links,
            udp_max_links: d.settings.udp_links,
            max_destinations: d.settings.addresses,
            known_routers: d.known_routers as u64,
            current_routers: d.current_routers as u64,
            tcp_links: d.tcp_links as u64,
            udp_links: d.udp_links as u64,
            sent_bytes: d.sent_bytes,
            accepted_bytes: d.accepted_bytes,
            discarded_bytes: d.discarded_bytes,
            udp_resends: d.udp_resends,
            dropped_messages: d.dropped_messages,
            maintenance_wakeups: d.maintenance_wakeups,
            relayed_tunnels: d.relayed_tunnels as u64,
            relay_accepted: d.relay.accepted,
            relay_refused: d.relay.refused,
            relay_dropped: d.relay.dropped,
            relay_received_bytes: d.relay.received,
            relay_sent_bytes: d.relay.sent,
            streams_queued_bytes: d.streams.queued,
            streams_received_bytes: d.streams.received,
            directory_queued_bytes: d.address_directory.queued,
            directory_received_bytes: d.address_directory.received,
            build_queued_bytes: d.tunnel_builds.queued,
            build_received_bytes: d.tunnel_builds.received,
            path_selection_misses: d.selection_misses,
            builds_attempted: d.builds.attempted,
            builds_successful: d.builds.success,
            builds_timed_out: d.builds.timeout,
            builds_rejected: d.builds.rejected,
            build_errors: d.builds.other_errors,
            consecutive_build_failures: d.builds.consecutive_failures,
            pending_builds: d.builds.pending as u64,
            inbound_tunnels: d.builds.inbound as u64,
            outbound_tunnels: d.builds.outbound as u64,
            bootstrap_successes: d.bootstrap.succeeded,
            bootstrap_failures: d.bootstrap.failed,
            source_failures: d.bootstrap.source_failures,
            routers_imported: d.bootstrap.imported,
            single_source_imports: d.bootstrap.single_source,
            snapshot: d.memory,
        }
    }
}

#[ComplexObject]
impl I2pRouterCounters {
    /// The bytes the router holds charged now, across every class.
    async fn memory_used_bytes(&self) -> u64 {
        self.snapshot
            .classes
            .iter()
            .map(|usage| usage.used as u64)
            .sum()
    }

    async fn memory(&self) -> Vec<I2pMemoryUsage> {
        self.snapshot
            .classes
            .into_iter()
            .map(|usage| I2pMemoryUsage {
                class: usage.class.into(),
                used_bytes: usage.used as u64,
                limit_bytes: usage.limit as u64,
                high_water_bytes: usage.high_water as u64,
                refusals: usage.refusals,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::I2pRouterStatus;
    use graphql_turbo::{EmptyMutation, EmptySubscription, Object, Schema};
    use weaver_i2p_router::driver::{Error, State};

    struct Failed;

    #[Object]
    impl Failed {
        #[graphql(name = "i2pRouterStatus")]
        async fn i2p_router_status(&self) -> I2pRouterStatus {
            I2pRouterStatus::new((State::failure(&Error::Random), None), false, false, false)
        }
    }

    #[tokio::test]
    async fn a_failed_random_source_is_served_as_blocked_with_its_own_reason() {
        let schema = Schema::new(Failed, EmptyMutation, EmptySubscription).unwrap();
        let result = schema.execute("{i2pRouterStatus {state reason}}").await;
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        let status = &serde_json::to_value(&result.data).unwrap()["i2pRouterStatus"];
        assert_eq!(status["state"], "BLOCKED");
        assert_eq!(status["reason"], "RANDOM_UNAVAILABLE");
    }
}
