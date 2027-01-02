// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_core::proxies::{LegWarning, LegWarnings, TunnelOverBudget};

// Each warning is its own reason, and the deprecated text says them one after
// another as it did.
#[test]
fn a_legs_warnings_are_reasons_that_read_as_the_old_text() {
    let mut warnings = LegWarnings::from(LegWarning::RestoredEgressMissing(9));
    warnings.add(LegWarning::DnsUnusable(NamesRefused::ProfileMissing(3)));
    warnings.add(LegWarning::OverBudget(TunnelOverBudget {
        egress: 0,
        proxy: 3,
        connections: 50,
        asked_bytes: (20 << 20) + 1,
        kept_bytes: 4 << 20,
        held_bytes: 16 << 20,
        held_connections: 30,
    }));
    let reasons = NetworkReason::warned(&warnings);
    assert_eq!(
        NetworkReason::text(&reasons).as_deref(),
        Some(
            "Restored egress 9 is missing; this leg is Down until its egress is repaired. The route's DNS cannot be used: DNS profile 3 does not exist. Nothing this leg dials by name is resolved until it is repaired. Usenet servers ask 50 connections of WireGuard proxy 3 on egress 0, 21 MiB, and the tunnel keeps 4 MiB for itself, over the 16 MiB it holds; usenet is held to 30."
        )
    );
    let [egress, dns, tunnel] = reasons.as_slice() else {
        panic!("three reasons");
    };
    assert_eq!(
        (egress.code, egress.egress_id),
        (NetworkReasonCode::RestoredEgressMissing, Some(9))
    );
    assert_eq!(
        (dns.code, dns.dns_fault, dns.dns_profile_id),
        (
            NetworkReasonCode::DnsUnusable,
            Some(RouteDnsFault::ProfileMissing),
            Some(3)
        )
    );
    assert_eq!(
        (
            tunnel.code,
            tunnel.egress_id,
            tunnel.proxy_id,
            tunnel.tunnel
        ),
        (
            NetworkReasonCode::TunnelOverBudget,
            Some(0),
            Some(3),
            Some(NetworkTunnelBudget {
                connections: 50,
                asked_bytes: (20 << 20) + 1,
                kept_bytes: 4 << 20,
                held_bytes: 16 << 20,
                held_connections: 30,
            })
        )
    );
    assert_eq!(NetworkReason::text(&[]), None);
}

#[test]
fn each_router_state_is_sent_typed_and_worded_as_before() {
    use I2pBlockedReason as Why;
    let cases = [
        (State::Off, I2pState::Off, None, "off"),
        (State::Idle, I2pState::Idle, None, "idle"),
        (
            State::Bootstrapping,
            I2pState::Bootstrapping,
            None,
            "bootstrapping",
        ),
        (State::Connecting, I2pState::Connecting, None, "connecting"),
        (
            State::Building,
            I2pState::Building,
            None,
            "building tunnels",
        ),
        (State::Ready, I2pState::Ready, None, "ready"),
        (State::Degraded, I2pState::Degraded, None, "degraded"),
        (State::RouteDown, I2pState::RouteDown, None, "route down"),
        (State::Stopping, I2pState::Stopping, None, "stopping"),
        (
            State::Blocked(Reason::NeedsSources),
            I2pState::Blocked,
            Some(Why::NeedsSources),
            "needs a bootstrap source",
        ),
        (
            State::Blocked(Reason::NeedsDns),
            I2pState::Blocked,
            Some(Why::NeedsDns),
            "needs a DNS profile for its bootstrap sources",
        ),
        (
            State::Blocked(Reason::InvalidSources),
            I2pState::Blocked,
            Some(Why::InvalidSources),
            "invalid bootstrap sources",
        ),
        (
            State::Blocked(Reason::BootstrapFailed),
            I2pState::Blocked,
            Some(Why::BootstrapFailed),
            "bootstrap failed",
        ),
        (
            State::Blocked(Reason::UnreadableIdentity),
            I2pState::Blocked,
            Some(Why::UnreadableIdentity),
            "unreadable identity",
        ),
        (
            State::Blocked(Reason::RandomUnavailable),
            I2pState::Blocked,
            Some(Why::RandomUnavailable),
            "random source unavailable",
        ),
        (
            State::Blocked(Reason::NoTransport),
            I2pState::Blocked,
            Some(Why::NoTransport),
            "no usable transport",
        ),
        (
            State::Blocked(Reason::Storage),
            I2pState::Blocked,
            Some(Why::Storage),
            "storage unavailable",
        ),
        (
            State::Blocked(Reason::LocalRecord),
            I2pState::Blocked,
            Some(Why::LocalRecord),
            "own record cannot be built",
        ),
    ];
    for (state, name, blocked_reason, note) in cases {
        let reason = NetworkReason::router(state, false);
        assert_eq!(reason.code, NetworkReasonCode::I2pRouter);
        assert_eq!(reason.message, format!("I2P router {note}"));
        assert_eq!(
            reason.router,
            Some(NetworkRouterStatus {
                state: name,
                blocked_reason,
                outbound_only: false,
            })
        );
    }
    assert_eq!(
        NetworkReason::router(State::Ready, true).message,
        "I2P router ready (outbound only)"
    );
}
