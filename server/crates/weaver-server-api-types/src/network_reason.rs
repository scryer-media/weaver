// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why a leg or an egress reads as it does, by code.

use graphql_turbo::{Enum, SimpleObject};
use weaver_i2p_router::driver::{Reason, State};
use weaver_server_core::proxies::{self as core, NamesRefused};

use crate::proxies::ProxyFaultCodeGql;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
#[graphql(name = "I2pState")]
pub enum I2pState {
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

impl From<State> for I2pState {
    fn from(state: State) -> Self {
        match state {
            State::Off => Self::Off,
            State::Idle => Self::Idle,
            State::Bootstrapping => Self::Bootstrapping,
            State::Connecting => Self::Connecting,
            State::Building => Self::Building,
            State::Ready => Self::Ready,
            State::Degraded => Self::Degraded,
            State::RouteDown => Self::RouteDown,
            State::Blocked(_) => Self::Blocked,
            State::Stopping => Self::Stopping,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
#[graphql(name = "I2pBlockedReason")]
pub enum I2pBlockedReason {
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

macro_rules! network_reason_codes {
    (
        cause { $($(#[$cause_meta:meta])* $cause:ident,)* }
        status { $($(#[$status_meta:meta])* $status:ident,)* }
    ) => {
        /// Which reason a leg or an egress reads as it does for.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
        pub enum NetworkReasonCode {
            $($(#[$cause_meta])* $cause,)*
            $($(#[$status_meta])* $status,)*
        }

        impl From<core::LegReasonCode> for NetworkReasonCode {
            fn from(code: core::LegReasonCode) -> Self {
                match code {
                    $(core::LegReasonCode::$cause => Self::$cause,)*
                }
            }
        }
    };
}

network_reason_codes! {
    cause {
        /// The operator turned the egress off.
        EgressDisabled,
        InterfaceMissing,
        InterfaceDown,
        NoUsableAddress,
        SourceAddressGone,
        EgressUnknown,
        /// The egress's download quota is used up.
        QuotaReached,
        /// The egress the leg names is gone.
        EgressMissing,
        /// The egress a restored leg names is gone.
        RestoredEgressMissing,
        /// The route's DNS answers nothing; `dnsFault` says why.
        DnsUnusable,
        /// Usenet asks more of the tunnel under the leg than it holds.
        TunnelOverBudget,
        ProxyMissing,
        ProxyDisabled,
        PoolMissing,
        PoolDisabled,
        /// No member of the pool is enabled.
        PoolEmpty,
        /// The leg's own last dial failed.
        DialFailed,
        /// The pool blocked the member for `fault`.
        MemberBlocked,
        /// The pool stopped.
        PoolGone,
        /// The proxy left the pool.
        MemberRemoved,
        /// The proxy changed in the pool.
        MemberReplaced,
        /// The pool no longer holds the member, for another reason.
        MemberLost,
        /// No session opened on the member `attempts` times in a row.
        MemberFailing,
        /// The last attempt of a proxy the leg goes through failed.
        ProxyFailing,
        /// Every member of a pool is down; `member` was the last to go.
        PoolFailing,
        /// A speed test runs with the leg taken down.
        TakenDown,
        /// A speed test runs with the leg's egress taken down.
        EgressTakenDown,
        /// A speed test runs with every rung of the leg taken down.
        RungsTakenDown,
    }
    status {
        /// The host's interfaces could not be read.
        InterfacesUnreadable,
        /// Every rung of the leg fails at a proxy; `fault` names the first.
        EveryRungFailing,
        /// Every rung of the leg is cooling down.
        RungsCooling,
        /// Where the built-in I2P router the leg uses stands; `router` says.
        #[graphql(name = "I2P_ROUTER")]
        I2pRouter,
    }
}

/// Why a route's DNS answers nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum RouteDnsFault {
    /// No route's DNS profile is in scope for the lookup.
    Unscoped,
    ProfileMissing,
    /// The profile names a server list that does not exist.
    ListMissing,
    /// The stored servers of a server list cannot be read.
    ListUnreadable,
    EgressMissing,
    /// The proxy's own DNS profile is not set.
    ProxyProfileUnset,
    /// The pool's leg names by no DNS profile.
    PoolLegUnnamed,
    /// The servers have no egress to be asked from.
    NoEgress,
    /// The proxy is to answer, and there is none at this stage.
    NoProxy,
    /// The WireGuard proxy carrying the proxy lists no DNS servers.
    CarrierListsNone,
    /// The WireGuard proxy lists no DNS servers.
    TunnelListsNone,
    /// Only a WireGuard proxy's answers can be validated.
    #[graphql(name = "ONLY_WIREGUARD_VALIDATES")]
    OnlyWireGuardValidates,
}

impl From<&NamesRefused> for RouteDnsFault {
    fn from(refused: &NamesRefused) -> Self {
        match refused {
            NamesRefused::Unscoped => Self::Unscoped,
            NamesRefused::ProfileMissing(_) => Self::ProfileMissing,
            NamesRefused::ListMissing(_) => Self::ListMissing,
            NamesRefused::ListUnreadable { .. } => Self::ListUnreadable,
            NamesRefused::EgressMissing(_) => Self::EgressMissing,
            NamesRefused::ProxyProfileUnset => Self::ProxyProfileUnset,
            NamesRefused::PoolLegUnnamed => Self::PoolLegUnnamed,
            NamesRefused::NoEgress => Self::NoEgress,
            NamesRefused::NoProxy => Self::NoProxy,
            NamesRefused::CarrierListsNone => Self::CarrierListsNone,
            NamesRefused::TunnelListsNone => Self::TunnelListsNone,
            NamesRefused::OnlyWireGuardValidates => Self::OnlyWireGuardValidates,
        }
    }
}

/// What a proxy or a dial failed of.
#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct NetworkReasonFault {
    /// The proxy that failed, when it is not the one the reason names.
    pub proxy_id: Option<u32>,
    pub code: ProxyFaultCodeGql,
    /// The values the client's sentence for the code may name. Empty when how
    /// long was waited is not known.
    pub params: graphql_turbo::Json<weaver_json::Map>,
    /// The failure in English, for a client with no sentence for its code.
    pub message: String,
}

/// What usenet asks of a tunnel, and what the tunnel holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
pub struct NetworkTunnelBudget {
    /// The connections usenet asks, and the bytes they come to.
    pub connections: u64,
    pub asked_bytes: u64,
    /// What the tunnel keeps for itself, and what it holds in all.
    pub kept_bytes: u64,
    pub held_bytes: u64,
    /// The connections usenet is held to.
    pub held_connections: u64,
}

/// Where the built-in I2P router stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
pub struct NetworkRouterStatus {
    pub state: I2pState,
    /// Why, when `state` is BLOCKED.
    pub blocked_reason: Option<I2pBlockedReason>,
    pub outbound_only: bool,
}

/// One reason a leg or an egress reads as it does: its code, and what it
/// names.
#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct NetworkReason {
    pub code: NetworkReasonCode,
    /// The reason in English, for a client with no sentence for its code.
    pub message: String,
    pub egress_id: Option<u32>,
    pub proxy_id: Option<u32>,
    pub pool_id: Option<u32>,
    /// The pool member that failed, by name.
    pub member: Option<String>,
    /// How many times in a row no session opened.
    pub attempts: Option<u32>,
    pub fault: Option<NetworkReasonFault>,
    pub dns_fault: Option<RouteDnsFault>,
    pub dns_profile_id: Option<u32>,
    pub dns_server_list_id: Option<u32>,
    pub tunnel: Option<NetworkTunnelBudget>,
    pub router: Option<NetworkRouterStatus>,
}

impl NetworkReason {
    pub fn new(code: NetworkReasonCode, message: String) -> Self {
        Self {
            code,
            message,
            egress_id: None,
            proxy_id: None,
            pool_id: None,
            member: None,
            attempts: None,
            fault: None,
            dns_fault: None,
            dns_profile_id: None,
            dns_server_list_id: None,
            tunnel: None,
            router: None,
        }
    }

    pub fn of(down: &core::LegDown) -> Vec<Self> {
        down.reasons().into_iter().map(Self::from).collect()
    }

    pub fn warned(warnings: &core::LegWarnings) -> Vec<Self> {
        warnings.reasons().into_iter().map(Self::from).collect()
    }

    /// Where the built-in I2P router stands.
    pub fn router(state: State, outbound_only: bool) -> Self {
        let (note, blocked_reason) = match state {
            State::Off => ("off", None),
            State::Idle => ("idle", None),
            State::Bootstrapping => ("bootstrapping", None),
            State::Connecting => ("connecting", None),
            State::Building => ("building tunnels", None),
            State::Ready => ("ready", None),
            State::Degraded => ("degraded", None),
            State::RouteDown => ("route down", None),
            State::Stopping => ("stopping", None),
            State::Blocked(reason) => (
                match reason {
                    Reason::NeedsSources => "needs a bootstrap source",
                    Reason::NeedsDns => "needs a DNS profile for its bootstrap sources",
                    Reason::InvalidSources => "invalid bootstrap sources",
                    Reason::BootstrapFailed => "bootstrap failed",
                    Reason::UnreadableIdentity => "unreadable identity",
                    Reason::RandomUnavailable => "random source unavailable",
                    Reason::NoTransport => "no usable transport",
                    Reason::Storage => "storage unavailable",
                    Reason::LocalRecord => "own record cannot be built",
                },
                Some(reason.into()),
            ),
        };
        let reachability = if outbound_only {
            " (outbound only)"
        } else {
            ""
        };
        Self {
            router: Some(NetworkRouterStatus {
                state: state.into(),
                blocked_reason,
                outbound_only,
            }),
            ..Self::new(
                NetworkReasonCode::I2pRouter,
                format!("I2P router {note}{reachability}"),
            )
        }
    }

    /// The reasons as the one English text they were sent as before each had
    /// a code. None when there is none.
    pub fn text(reasons: &[Self]) -> Option<String> {
        let (first, rest) = reasons.split_first()?;
        let mut text = first.message.clone();
        let mut after_router = first.router.is_some();
        for reason in rest {
            text.push_str(if after_router { " · " } else { " " });
            text.push_str(&reason.message);
            after_router = reason.router.is_some();
        }
        Some(text)
    }
}

impl From<core::LegReason> for NetworkReason {
    fn from(reason: core::LegReason) -> Self {
        let mut told = Self {
            egress_id: reason.egress,
            proxy_id: reason.proxy,
            pool_id: reason.pool,
            member: reason.member,
            attempts: reason.attempts,
            fault: reason.fault.map(|failed| NetworkReasonFault {
                proxy_id: failed.proxy,
                code: failed.fault.code().into(),
                params: graphql_turbo::Json(failed.params()),
                message: failed.fault.to_string(),
            }),
            tunnel: reason.tunnel.map(|tunnel| NetworkTunnelBudget {
                connections: tunnel.connections as u64,
                asked_bytes: tunnel.asked_bytes,
                kept_bytes: tunnel.kept_bytes,
                held_bytes: tunnel.held_bytes,
                held_connections: tunnel.held_connections as u64,
            }),
            ..Self::new(reason.code.into(), reason.message)
        };
        if let Some(refused) = &reason.dns {
            told.dns_fault = Some(refused.into());
            match refused {
                NamesRefused::ProfileMissing(id) => told.dns_profile_id = Some(*id),
                NamesRefused::ListUnreadable { list, .. } => told.dns_server_list_id = Some(*list),
                NamesRefused::EgressMissing(id) => told.egress_id = Some(*id),
                NamesRefused::Unscoped
                | NamesRefused::ListMissing(_)
                | NamesRefused::ProxyProfileUnset
                | NamesRefused::PoolLegUnnamed
                | NamesRefused::NoEgress
                | NamesRefused::NoProxy
                | NamesRefused::CarrierListsNone
                | NamesRefused::TunnelListsNone
                | NamesRefused::OnlyWireGuardValidates => {}
            }
        }
        told
    }
}

#[cfg(test)]
#[path = "network_reason_tests.rs"]
mod tests;
