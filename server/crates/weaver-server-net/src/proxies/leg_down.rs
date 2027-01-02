// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why an egress, a leg, a rung or a pool member carries nothing now, one
//! variant per cause. The operator reads each through its `Display`.

use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use weaver_tunnel::pipe::{DialError, FailingHop, NamesRefused};
use weaver_tunnel::resolution::Replicate as _;
use weaver_tunnel::{Skip, TunnelError};

use super::ProxyFault;

/// A failure held by all who report it, for one that cannot be copied. Two
/// are equal when they say the same.
pub struct Held<E>(Arc<E>);

impl<E> Clone for Held<E> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<E> Held<E> {
    pub fn new(error: E) -> Self {
        Self(Arc::new(error))
    }
}

impl<E> From<Arc<E>> for Held<E> {
    fn from(error: Arc<E>) -> Self {
        Self(error)
    }
}

impl<E> std::ops::Deref for Held<E> {
    type Target = E;

    fn deref(&self) -> &E {
        &self.0
    }
}

impl<E: Display> Display for Held<E> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<E: Display> fmt::Debug for Held<E> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<E: Display> PartialEq for Held<E> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.to_string() == other.0.to_string()
    }
}

impl<E: Display> Eq for Held<E> {}

impl<E: std::error::Error> std::error::Error for Held<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegDown {
    /// The operator turned the egress off.
    EgressDisabled,
    InterfaceMissing,
    InterfaceDown,
    NoUsableAddress,
    SourceAddressGone,
    /// The host's interfaces could not be read.
    EgressUnknown,
    /// The egress's download quota is used up.
    QuotaReached,
    /// The egress the leg names is gone, with the warning saved for the leg
    /// when one was.
    EgressMissing {
        egress_id: u32,
        warning: Option<LegWarnings>,
    },
    ProxyMissing(u32),
    ProxyDisabled(u32),
    PoolMissing(u32),
    PoolDisabled(u32),
    /// No member of the pool is enabled.
    PoolEmpty(u32),
    /// The leg's own last dial failed.
    Dial(Held<DialError>),
    /// The pool blocked the member for this.
    MemberBlocked(Held<TunnelError>),
    /// The pool no longer holds the member.
    MemberLost(Skip),
    /// No session opened on the member this many times in a row, with the
    /// hop of its path that fails when one is known.
    MemberFailing {
        proxy: u32,
        failed: u32,
        hop: Option<FailingHop>,
    },
    /// The last attempt of a proxy the leg goes through failed.
    ProxyFailing(ProxyFault),
    /// Every member of a pool is down: the last one to go, by name, and what
    /// its last attempt failed of.
    PoolFailing {
        member: String,
        fault: ProxyFault,
    },
    /// A speed test runs with the leg taken down.
    TakenDown,
    /// A speed test runs with the leg's egress taken down.
    EgressTakenDown(u32),
    /// A speed test runs with every rung of the leg taken down.
    RungsTakenDown,
    /// What a fixture says of a leg it holds down.
    #[cfg(any(test, feature = "test-support"))]
    Said(String),
}

impl LegDown {
    pub fn dial(error: &DialError) -> Self {
        Self::Dial(Held::new(error.replicate()))
    }

    pub fn blocked(error: &TunnelError) -> Self {
        Self::MemberBlocked(Held::new(error.clone()))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn said(text: impl Into<String>) -> Self {
        Self::Said(text.into())
    }
}

impl Display for LegDown {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::EgressDisabled => f.write_str("Disabled"),
            Self::InterfaceMissing => f.write_str("Interface is missing"),
            Self::InterfaceDown => f.write_str("Interface is down"),
            Self::NoUsableAddress => f.write_str("No usable address for this destination"),
            Self::SourceAddressGone => f.write_str("Source address is unavailable"),
            Self::EgressUnknown => f.write_str("Egress health is unknown"),
            Self::QuotaReached => f.write_str("Quota reached"),
            Self::EgressMissing {
                warning: Some(warning),
                ..
            } => write!(f, "{warning}"),
            Self::EgressMissing {
                egress_id,
                warning: None,
            } => write!(f, "{}", LegWarning::EgressMissing(*egress_id)),
            Self::ProxyMissing(id) => write!(f, "proxy {id} does not exist"),
            Self::ProxyDisabled(id) => write!(f, "proxy {id} is disabled"),
            Self::PoolMissing(id) => write!(f, "pool {id} does not exist"),
            Self::PoolDisabled(id) => write!(f, "pool {id} is disabled"),
            Self::PoolEmpty(id) => write!(f, "pool {id} has no member that is enabled"),
            Self::Dial(error) => write!(f, "{error}"),
            Self::MemberBlocked(error) => write!(f, "{error}"),
            Self::MemberLost(skip) => write!(f, "{skip}"),
            Self::MemberFailing { proxy, failed, hop } => {
                write!(f, "proxy {proxy} opened no session {failed} times in a row")?;
                match hop {
                    Some(hop) => write!(f, ": proxy {}: {}", hop.proxy, hop.fault),
                    None => Ok(()),
                }
            }
            Self::ProxyFailing(fault) => write!(f, "{fault}"),
            Self::PoolFailing { member, fault } => write!(f, "{member}: {fault}"),
            Self::TakenDown => f.write_str("leg taken down"),
            Self::EgressTakenDown(id) => write!(f, "egress {id} taken down"),
            Self::RungsTakenDown => f.write_str("every rung is down"),
            #[cfg(any(test, feature = "test-support"))]
            Self::Said(text) => f.write_str(text),
        }
    }
}

impl std::error::Error for LegDown {}

/// What a leg as saved cannot do, or does only in part, told beside its
/// health, one variant per cause.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegWarning {
    /// The saved leg names an egress that is gone.
    RestoredEgressMissing(u32),
    /// The leg names an egress that is gone, and nothing was saved of it.
    EgressMissing(u32),
    /// The route's DNS answers nothing.
    DnsUnusable(NamesRefused),
    /// Usenet asks more of the tunnel under the leg than it holds.
    OverBudget(TunnelOverBudget),
}

/// A tunnel usenet asks more of than it holds: the totals, and what usenet
/// is held to as its sockets open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TunnelOverBudget {
    pub egress: u32,
    pub proxy: u32,
    /// The connections usenet asks, and the bytes they come to.
    pub connections: usize,
    pub asked_bytes: u64,
    /// What the tunnel keeps for itself, and what it holds in all.
    pub kept_bytes: u64,
    pub held_bytes: u64,
    /// The connections usenet is held to.
    pub held_connections: usize,
}

impl Display for TunnelOverBudget {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        const MIB: u64 = 1024 * 1024;
        write!(
            f,
            "Usenet servers ask {} connections of WireGuard proxy {} on egress {}, {} MiB, and the tunnel keeps {} MiB for itself, over the {} MiB it holds; usenet is held to {}.",
            self.connections,
            self.proxy,
            self.egress,
            self.asked_bytes.div_ceil(MIB),
            self.kept_bytes.div_ceil(MIB),
            self.held_bytes / MIB,
            self.held_connections,
        )
    }
}

impl Display for LegWarning {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::RestoredEgressMissing(id) => write!(
                f,
                "Restored egress {id} is missing; this leg is Down until its egress is repaired."
            ),
            Self::EgressMissing(id) => write!(
                f,
                "Egress {id} is missing; this leg is Down until its egress is repaired."
            ),
            Self::DnsUnusable(refused) => write!(
                f,
                "The route's DNS cannot be used: {refused}. Nothing this leg dials by name is resolved until it is repaired."
            ),
            Self::OverBudget(tunnel) => write!(f, "{tunnel}"),
        }
    }
}

/// Every warning of one leg, in the order they were found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegWarnings(Vec<LegWarning>);

impl LegWarnings {
    pub fn add(&mut self, warning: LegWarning) {
        self.0.push(warning);
    }

    pub fn iter(&self) -> impl Iterator<Item = &LegWarning> {
        self.0.iter()
    }
}

impl From<LegWarning> for LegWarnings {
    fn from(warning: LegWarning) -> Self {
        Self(vec![warning])
    }
}

impl Display for LegWarnings {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for (position, warning) in self.0.iter().enumerate() {
            if position > 0 {
                f.write_str(" ")?;
            }
            write!(f, "{warning}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "leg_down_tests.rs"]
mod tests;
