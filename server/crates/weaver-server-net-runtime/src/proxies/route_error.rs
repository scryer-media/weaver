// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why a route, a draft of one, or a dialer or bridge on its legs could not
//! be built, by kind. Each kind words itself as a plain sentence for the
//! caller that reports it.

use std::fmt::{self, Display, Formatter};

use weaver_server_net::proxies::weighted::AllocationError;
use weaver_tunnel::TunnelError;

use super::runtime::ROUTES_CHANGING;
use super::{Held, LegDown, NetworkRefusal};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteError {
    // A route the operator may not save, refused by its own code.
    Refused(NetworkRefusal),
    // A part the route names that is gone.
    Missing(MissingPart),
    // The consumer the route is for is gone.
    ConsumerGone,
    // A proxy whose saved settings cannot make the hop the route asks for.
    Invalid(HopInvalid),
    // The routes are mid-reload.
    Changing,
    // The proxy runtime has stopped.
    Stopped,
    // The runtime holds as many live routes as it allows.
    Full,
    // The route could not take its legs or its connections.
    Allocation(AllocationError),
    // The leg, or the pool member asked for, carries nothing now.
    LegDown(LegDown),
    // The pool holds no such member that could carry a session.
    MemberUnusable { proxy: u32, pool: u32 },
    // The consumer's route carries its own connections alone.
    NoFetches(FetchlessRoute),
    // A fault inside Weaver.
    Fault(RouteFault),
}

// A part of a route that is not there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingPart {
    Egress,
    Proxy,
    Pool,
    // The route holds no leg at the position asked for.
    Leg,
    DraftLeg,
    // The leg's path holds no pool.
    LegPool,
    ChainHop,
    // No route has started this pool.
    RunningPool(u32),
    RunningRoute,
    UsablePath,
}

// The consumers whose routes carry no fetches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchlessRoute {
    Server,
    Share,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HopInvalid {
    // The proxy's saved settings make no tunnel.
    Settings(Held<TunnelError>),
    WireGuardBeneath,
    Http3NotFirst,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteFault {
    Http3(Held<TunnelError>),
    // The leg's path could not be written down for comparison.
    Bridge(BridgeFault),
}

// Why no local bridge, or no client on one, could be had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BridgeFault {
    Credentials,
    Start(Held<TunnelError>),
    // The bridge has no address to reach it at.
    Address(Held<std::io::Error>),
    // The HTTP client could not be built onto it.
    Client(Held<reqwest::Error>),
}

impl RouteError {
    pub(super) fn settings(error: TunnelError) -> Self {
        Self::Invalid(HopInvalid::Settings(Held::new(error)))
    }
}

impl Display for RouteError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(refusal) => write!(f, "{refusal}"),
            Self::Missing(part) => write!(f, "{part}"),
            Self::ConsumerGone => f.write_str("routing consumer no longer exists"),
            Self::Invalid(invalid) => write!(f, "{invalid}"),
            Self::Changing => f.write_str(ROUTES_CHANGING),
            Self::Stopped => f.write_str("proxy runtime is stopped"),
            Self::Full => f.write_str("too many active consumer routes"),
            Self::Allocation(error) => write!(f, "{error}"),
            Self::LegDown(down) => write!(f, "{down}"),
            Self::MemberUnusable { proxy, pool } => {
                write!(f, "proxy {proxy} cannot be used in pool {pool}")
            }
            Self::NoFetches(route) => write!(f, "{route}"),
            Self::Fault(fault) => write!(f, "{fault}"),
        }
    }
}

impl Display for MissingPart {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Egress => "egress does not exist",
            Self::Proxy => "proxy does not exist",
            Self::Pool => "proxy pool does not exist",
            Self::Leg => "the route has no such leg",
            Self::DraftLeg => "draft leg does not exist",
            Self::LegPool => "the leg has no pool",
            Self::ChainHop => "empty chain",
            Self::RunningPool(pool) => return write!(f, "pool {pool} is not running"),
            Self::RunningRoute => "the route is not running",
            Self::UsablePath => "the leg has no path it may use now",
        })
    }
}

impl Display for FetchlessRoute {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Server => "a server's route does not carry fetches",
            Self::Share => "a share's route does not carry fetches",
        })
    }
}

impl Display for HopInvalid {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settings(error) => write!(f, "{error}"),
            Self::WireGuardBeneath => f.write_str(
                "WireGuard must be the first hop on an egress or sit directly on another WireGuard hop",
            ),
            Self::Http3NotFirst => f.write_str("HTTP/3 must be the first hop on an egress"),
        }
    }
}

impl Display for RouteFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http3(error) => write!(f, "{error}"),
            Self::Bridge(fault) => write!(f, "{fault}"),
        }
    }
}

impl Display for BridgeFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Credentials => f.write_str("could not generate bridge credentials"),
            Self::Start(error) => write!(f, "{error}"),
            Self::Address(error) => write!(f, "{error}"),
            Self::Client(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for RouteError {}

impl std::error::Error for BridgeFault {}

impl From<NetworkRefusal> for RouteError {
    fn from(refusal: NetworkRefusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<MissingPart> for RouteError {
    fn from(part: MissingPart) -> Self {
        Self::Missing(part)
    }
}

impl From<LegDown> for RouteError {
    fn from(down: LegDown) -> Self {
        Self::LegDown(down)
    }
}

impl From<AllocationError> for RouteError {
    fn from(error: AllocationError) -> Self {
        Self::Allocation(error)
    }
}

impl From<BridgeFault> for RouteError {
    fn from(fault: BridgeFault) -> Self {
        Self::Fault(RouteFault::Bridge(fault))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_kind_words_itself_as_the_sentence_it_replaced() {
        let refusal = NetworkRefusal::PoolGone;
        let said = |part: MissingPart| RouteError::Missing(part);
        let cases = [
            (RouteError::Refused(refusal.clone()), refusal.to_string()),
            (said(MissingPart::Egress), "egress does not exist".into()),
            (said(MissingPart::Proxy), "proxy does not exist".into()),
            (said(MissingPart::Pool), "proxy pool does not exist".into()),
            (said(MissingPart::Leg), "the route has no such leg".into()),
            (
                said(MissingPart::DraftLeg),
                "draft leg does not exist".into(),
            ),
            (said(MissingPart::LegPool), "the leg has no pool".into()),
            (said(MissingPart::ChainHop), "empty chain".into()),
            (
                said(MissingPart::RunningPool(4)),
                "pool 4 is not running".into(),
            ),
            (
                said(MissingPart::RunningRoute),
                "the route is not running".into(),
            ),
            (
                said(MissingPart::UsablePath),
                "the leg has no path it may use now".into(),
            ),
            (
                RouteError::ConsumerGone,
                "routing consumer no longer exists".into(),
            ),
            (
                RouteError::Invalid(HopInvalid::Http3NotFirst),
                "HTTP/3 must be the first hop on an egress".into(),
            ),
            (
                RouteError::Invalid(HopInvalid::WireGuardBeneath),
                "WireGuard must be the first hop on an egress or sit directly on another \
                 WireGuard hop"
                    .into(),
            ),
            (RouteError::Changing, ROUTES_CHANGING.into()),
            (RouteError::Stopped, "proxy runtime is stopped".into()),
            (RouteError::Full, "too many active consumer routes".into()),
            (
                RouteError::Allocation(AllocationError::LegCount),
                "a dialer is required for every leg".into(),
            ),
            (
                RouteError::LegDown(LegDown::ProxyDisabled(3)),
                "proxy 3 is disabled".into(),
            ),
            (
                RouteError::MemberUnusable { proxy: 3, pool: 7 },
                "proxy 3 cannot be used in pool 7".into(),
            ),
            (
                RouteError::NoFetches(FetchlessRoute::Server),
                "a server's route does not carry fetches".into(),
            ),
            (
                RouteError::NoFetches(FetchlessRoute::Share),
                "a share's route does not carry fetches".into(),
            ),
            (
                BridgeFault::Credentials.into(),
                "could not generate bridge credentials".into(),
            ),
        ];
        for (error, sentence) in cases {
            let sentence: String = sentence;
            assert_eq!(error.to_string(), sentence);
        }
    }
}
