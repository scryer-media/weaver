// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// These sentences reach the operator through the API's health reasons and
// the torrent clients' status line.
#[test]
fn each_cause_words_itself_as_the_sentence_the_operator_reads() {
    let hop = FailingHop {
        proxy: 6,
        fault: ProxyFault::ConnectionClosed,
    };
    let refused = DialError::Refused(std::io::Error::other("nobody listens"));
    let blocked = weaver_tunnel::HopFault::TrustUnavailable.engine();
    let cases = [
        (LegDown::EgressDisabled, "Disabled".to_owned()),
        (LegDown::InterfaceMissing, "Interface is missing".into()),
        (LegDown::InterfaceDown, "Interface is down".into()),
        (
            LegDown::NoUsableAddress,
            "No usable address for this destination".into(),
        ),
        (
            LegDown::SourceAddressGone,
            "Source address is unavailable".into(),
        ),
        (LegDown::EgressUnknown, "Egress health is unknown".into()),
        (LegDown::QuotaReached, "Quota reached".into()),
        (
            LegDown::EgressMissing {
                egress_id: 7,
                warning: None,
            },
            "Egress 7 is missing; this leg is Down until its egress is repaired.".into(),
        ),
        (
            LegDown::EgressMissing {
                egress_id: 7,
                warning: Some(LegWarning::RestoredEgressMissing(7).into()),
            },
            "Restored egress 7 is missing; this leg is Down until its egress is repaired.".into(),
        ),
        (LegDown::ProxyMissing(5), "proxy 5 does not exist".into()),
        (LegDown::ProxyDisabled(5), "proxy 5 is disabled".into()),
        (LegDown::PoolMissing(9), "pool 9 does not exist".into()),
        (LegDown::PoolDisabled(9), "pool 9 is disabled".into()),
        (
            LegDown::PoolEmpty(9),
            "pool 9 has no member that is enabled".into(),
        ),
        (LegDown::dial(&refused), refused.to_string()),
        (LegDown::blocked(&blocked), blocked.to_string()),
        (
            LegDown::MemberLost(Skip::NotAMember { proxy: 5, pool: 9 }),
            "proxy 5 is no longer a member of pool 9".into(),
        ),
        (
            LegDown::MemberFailing {
                proxy: 5,
                failed: 2,
                hop: None,
            },
            "proxy 5 opened no session 2 times in a row".into(),
        ),
        (
            LegDown::MemberFailing {
                proxy: 5,
                failed: 3,
                hop: Some(hop.clone()),
            },
            format!(
                "proxy 5 opened no session 3 times in a row: proxy 6: {}",
                hop.fault
            ),
        ),
        (
            LegDown::ProxyFailing(ProxyFault::ConnectionClosed),
            ProxyFault::ConnectionClosed.to_string(),
        ),
        (
            LegDown::PoolFailing {
                member: "wg-6".into(),
                fault: ProxyFault::ConnectionClosed,
            },
            format!("wg-6: {}", ProxyFault::ConnectionClosed),
        ),
        (LegDown::TakenDown, "leg taken down".into()),
        (LegDown::EgressTakenDown(4), "egress 4 taken down".into()),
        (LegDown::RungsTakenDown, "every rung is down".into()),
    ];
    for (cause, sentence) in cases {
        assert_eq!(cause.to_string(), sentence);
    }
}

// The warnings the flow shows beside a leg, joined in the order found.
#[test]
fn a_legs_warnings_read_as_sentences_one_after_another() {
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
    assert_eq!(
        warnings.to_string(),
        format!(
            "Restored egress 9 is missing; this leg is Down until its egress is repaired. The route's DNS cannot be used: {}. Nothing this leg dials by name is resolved until it is repaired. Usenet servers ask 50 connections of WireGuard proxy 3 on egress 0, 21 MiB, and the tunnel keeps 4 MiB for itself, over the 16 MiB it holds; usenet is held to 30.",
            NamesRefused::ProfileMissing(3)
        )
    );
}

// A leg that restates the same failure has not changed.
#[test]
fn two_dial_failures_that_say_the_same_are_the_same_cause() {
    let refused =
        |text: &str| LegDown::dial(&DialError::Refused(std::io::Error::other(text.to_owned())));
    assert_eq!(refused("nobody listens"), refused("nobody listens"));
    assert_ne!(refused("nobody listens"), refused("gone"));
}
