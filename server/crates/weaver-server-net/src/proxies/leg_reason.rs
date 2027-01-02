// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why a leg or an egress reads as it does, flat enough for an edge to send:
//! a code, the ids it names, and the sentence the operator reads.

use std::time::Duration;

use weaver_tunnel::pipe::DialError;
// A `LegReason` carries one.
pub use weaver_tunnel::pipe::NamesRefused;
use weaver_tunnel::{Skip, TunnelError};

use super::leg_down::{LegDown, LegWarning, LegWarnings, TunnelOverBudget};
use super::{ProxyFault, ProxyFaultCode, fault_params};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegReasonCode {
    EgressDisabled,
    InterfaceMissing,
    InterfaceDown,
    NoUsableAddress,
    SourceAddressGone,
    EgressUnknown,
    QuotaReached,
    EgressMissing,
    RestoredEgressMissing,
    DnsUnusable,
    TunnelOverBudget,
    ProxyMissing,
    ProxyDisabled,
    PoolMissing,
    PoolDisabled,
    PoolEmpty,
    DialFailed,
    MemberBlocked,
    /// The pool stopped.
    PoolGone,
    /// The proxy left the pool.
    MemberRemoved,
    /// The proxy changed in the pool.
    MemberReplaced,
    /// The pool no longer holds the member, for another reason.
    MemberLost,
    MemberFailing,
    ProxyFailing,
    PoolFailing,
    TakenDown,
    EgressTakenDown,
    RungsTakenDown,
}

/// What a proxy or a dial failed of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegFault {
    /// The proxy that failed, when it is not the one the reason names.
    pub proxy: Option<u32>,
    pub fault: ProxyFault,
    /// False when how long was waited is not known, so the fault's seconds
    /// say nothing.
    timed: bool,
}

impl LegFault {
    fn of(fault: &ProxyFault) -> Self {
        Self {
            proxy: None,
            fault: fault.clone(),
            timed: true,
        }
    }

    // A failure whose own timeout is not known here.
    fn untimed(fault: ProxyFault) -> Self {
        let timed = !matches!(
            fault.code(),
            ProxyFaultCode::TimedOut | ProxyFaultCode::UdpTimedOut
        );
        Self {
            proxy: None,
            fault,
            timed,
        }
    }

    /// The values the fault's sentence may name.
    pub fn params(&self) -> weaver_json::Map {
        if self.timed {
            fault_params(&self.fault)
        } else {
            weaver_json::Map::new()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegReason {
    pub code: LegReasonCode,
    /// The sentence the operator reads, as the cause words itself.
    pub message: String,
    pub egress: Option<u32>,
    pub proxy: Option<u32>,
    pub pool: Option<u32>,
    /// How many times in a row no session opened.
    pub attempts: Option<u32>,
    /// The pool member that failed, by name.
    pub member: Option<String>,
    pub fault: Option<LegFault>,
    pub dns: Option<NamesRefused>,
    pub tunnel: Option<TunnelOverBudget>,
}

impl LegReason {
    fn new(code: LegReasonCode, message: String) -> Self {
        Self {
            code,
            message,
            egress: None,
            proxy: None,
            pool: None,
            attempts: None,
            member: None,
            fault: None,
            dns: None,
            tunnel: None,
        }
    }

    fn egress(mut self, id: u32) -> Self {
        self.egress = Some(id);
        self
    }

    fn proxy(mut self, id: u32) -> Self {
        self.proxy = Some(id);
        self
    }

    fn pool(mut self, id: u32) -> Self {
        self.pool = Some(id);
        self
    }

    fn fault(mut self, fault: LegFault) -> Self {
        self.fault = Some(fault);
        self
    }

    fn dial(error: &DialError, message: String) -> Self {
        let told = Self::new(LegReasonCode::DialFailed, message)
            .fault(LegFault::untimed(error.fault(Duration::ZERO)));
        match error {
            DialError::Hop { proxy, .. } => told.proxy(*proxy),
            DialError::Skipped(_)
            | DialError::AtCapacity(_)
            | DialError::SessionBudget
            | DialError::Bind(_)
            | DialError::Egress(_)
            | DialError::Destination(_)
            | DialError::Refused(_)
            | DialError::I2p(_)
            | DialError::I2pNameOffI2p { .. }
            | DialError::NotAnI2pName { .. }
            | DialError::Timeout { .. }
            | DialError::Fatal(_) => told,
        }
    }

    fn blocked(error: &TunnelError, message: String) -> Self {
        Self::new(LegReasonCode::MemberBlocked, message).fault(LegFault::untimed(
            weaver_tunnel::fault::classify(error, Duration::ZERO),
        ))
    }

    fn lost(skip: &Skip, message: String) -> Self {
        let told = |code| Self::new(code, message);
        match skip {
            Skip::PoolGone { pool } => told(LegReasonCode::PoolGone).pool(*pool),
            Skip::NotAMember { proxy, pool } => {
                told(LegReasonCode::MemberRemoved).proxy(*proxy).pool(*pool)
            }
            Skip::MemberReplaced { proxy, pool } => told(LegReasonCode::MemberReplaced)
                .proxy(*proxy)
                .pool(*pool),
            Skip::RungsUnavailable
            | Skip::NoneOfCheckedAddresses { .. }
            | Skip::NoCompatibleAddress
            | Skip::NoDestination
            | Skip::DatagramsOnly
            | Skip::ConnectionsOnly
            | Skip::NamesOnly
            | Skip::LegRevoked
            | Skip::LegStreamLimit
            | Skip::LegChanged
            | Skip::LegChangedInSetup
            | Skip::NotI2pLeg
            | Skip::RouteChanged
            | Skip::SourceRefused
            | Skip::NoPoolMember
            | Skip::PoolMemberChanged
            | Skip::PoolMemberRemoved
            | Skip::PoolMembersChanged
            | Skip::PoolStopped
            | Skip::NoCandidate(_)
            | Skip::ProxyDisabled(_)
            | Skip::PoolDisabled(_)
            | Skip::CannotCarry { .. }
            | Skip::EgressMissing(_) => told(LegReasonCode::MemberLost),
        }
    }
}

impl LegDown {
    /// The cause as the edge sends it: one reason, or each warning saved for
    /// a leg whose egress is gone. Their messages, a space apart, are what
    /// the cause says.
    pub fn reasons(&self) -> Vec<LegReason> {
        use LegReasonCode as Code;
        let told = |code| LegReason::new(code, self.to_string());
        vec![match self {
            Self::EgressMissing {
                warning: Some(warnings),
                ..
            } => return warnings.reasons(),
            Self::EgressMissing {
                egress_id,
                warning: None,
            } => told(Code::EgressMissing).egress(*egress_id),
            Self::EgressDisabled => told(Code::EgressDisabled),
            Self::InterfaceMissing => told(Code::InterfaceMissing),
            Self::InterfaceDown => told(Code::InterfaceDown),
            Self::NoUsableAddress => told(Code::NoUsableAddress),
            Self::SourceAddressGone => told(Code::SourceAddressGone),
            Self::EgressUnknown => told(Code::EgressUnknown),
            Self::QuotaReached => told(Code::QuotaReached),
            Self::ProxyMissing(id) => told(Code::ProxyMissing).proxy(*id),
            Self::ProxyDisabled(id) => told(Code::ProxyDisabled).proxy(*id),
            Self::PoolMissing(id) => told(Code::PoolMissing).pool(*id),
            Self::PoolDisabled(id) => told(Code::PoolDisabled).pool(*id),
            Self::PoolEmpty(id) => told(Code::PoolEmpty).pool(*id),
            Self::Dial(error) => LegReason::dial(error, self.to_string()),
            Self::MemberBlocked(error) => LegReason::blocked(error, self.to_string()),
            Self::MemberLost(skip) => LegReason::lost(skip, self.to_string()),
            Self::MemberFailing { proxy, failed, hop } => LegReason {
                attempts: Some(*failed),
                fault: hop.as_ref().map(|hop| LegFault {
                    proxy: Some(hop.proxy),
                    ..LegFault::of(&hop.fault)
                }),
                ..told(Code::MemberFailing).proxy(*proxy)
            },
            Self::ProxyFailing(fault) => told(Code::ProxyFailing).fault(LegFault::of(fault)),
            Self::PoolFailing { member, fault } => LegReason {
                member: Some(member.clone()),
                ..told(Code::PoolFailing).fault(LegFault::of(fault))
            },
            Self::TakenDown => told(Code::TakenDown),
            Self::EgressTakenDown(id) => told(Code::EgressTakenDown).egress(*id),
            Self::RungsTakenDown => told(Code::RungsTakenDown),
            // A fixture stands a leg down as a failed dial would.
            #[cfg(any(test, feature = "test-support"))]
            Self::Said(_) => told(Code::DialFailed),
        }]
    }
}

impl LegWarnings {
    /// Each warning as the edge sends it, in the order they were found.
    pub fn reasons(&self) -> Vec<LegReason> {
        self.iter()
            .map(|warning| {
                let told = |code| LegReason::new(code, warning.to_string());
                match warning {
                    LegWarning::RestoredEgressMissing(id) => {
                        told(LegReasonCode::RestoredEgressMissing).egress(*id)
                    }
                    LegWarning::EgressMissing(id) => told(LegReasonCode::EgressMissing).egress(*id),
                    LegWarning::DnsUnusable(refused) => LegReason {
                        dns: Some(refused.clone()),
                        ..told(LegReasonCode::DnsUnusable)
                    },
                    LegWarning::OverBudget(tunnel) => LegReason {
                        tunnel: Some(*tunnel),
                        ..told(LegReasonCode::TunnelOverBudget)
                            .egress(tunnel.egress)
                            .proxy(tunnel.proxy)
                    },
                }
            })
            .collect()
    }
}
