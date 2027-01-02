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

// The edge sends each cause as its own code with the ids it names, and the
// messages together say what the cause says.
#[test]
fn each_cause_is_sent_as_its_code_and_what_it_names() {
    use crate::proxies::LegReasonCode as Code;
    let hop = FailingHop {
        proxy: 6,
        fault: ProxyFault::ConnectionClosed,
    };
    let lost = |skip| LegDown::MemberLost(skip);
    let gone = |warning| LegDown::EgressMissing {
        egress_id: 7,
        warning,
    };
    let failing = |hop| LegDown::MemberFailing {
        proxy: 5,
        failed: 3,
        hop,
    };
    // The code, then the egress, proxy and pool it names.
    let cases = [
        (LegDown::EgressDisabled, Code::EgressDisabled, [None; 3]),
        (LegDown::InterfaceMissing, Code::InterfaceMissing, [None; 3]),
        (LegDown::InterfaceDown, Code::InterfaceDown, [None; 3]),
        (LegDown::NoUsableAddress, Code::NoUsableAddress, [None; 3]),
        (
            LegDown::SourceAddressGone,
            Code::SourceAddressGone,
            [None; 3],
        ),
        (LegDown::EgressUnknown, Code::EgressUnknown, [None; 3]),
        (LegDown::QuotaReached, Code::QuotaReached, [None; 3]),
        (gone(None), Code::EgressMissing, [Some(7), None, None]),
        (
            gone(Some(LegWarning::RestoredEgressMissing(7).into())),
            Code::RestoredEgressMissing,
            [Some(7), None, None],
        ),
        (
            LegDown::ProxyMissing(5),
            Code::ProxyMissing,
            [None, Some(5), None],
        ),
        (
            LegDown::ProxyDisabled(5),
            Code::ProxyDisabled,
            [None, Some(5), None],
        ),
        (
            LegDown::PoolMissing(9),
            Code::PoolMissing,
            [None, None, Some(9)],
        ),
        (
            LegDown::PoolDisabled(9),
            Code::PoolDisabled,
            [None, None, Some(9)],
        ),
        (
            LegDown::PoolEmpty(9),
            Code::PoolEmpty,
            [None, None, Some(9)],
        ),
        (
            LegDown::dial(&DialError::Hop {
                proxy: 4,
                source: weaver_tunnel::HopFault::TrustUnavailable.engine(),
            }),
            Code::DialFailed,
            [None, Some(4), None],
        ),
        (
            LegDown::blocked(&weaver_tunnel::HopFault::TrustUnavailable.engine()),
            Code::MemberBlocked,
            [None; 3],
        ),
        (
            lost(Skip::PoolGone { pool: 9 }),
            Code::PoolGone,
            [None, None, Some(9)],
        ),
        (
            lost(Skip::NotAMember { proxy: 5, pool: 9 }),
            Code::MemberRemoved,
            [None, Some(5), Some(9)],
        ),
        (
            lost(Skip::MemberReplaced { proxy: 5, pool: 9 }),
            Code::MemberReplaced,
            [None, Some(5), Some(9)],
        ),
        (lost(Skip::PoolStopped), Code::MemberLost, [None; 3]),
        (failing(None), Code::MemberFailing, [None, Some(5), None]),
        (
            failing(Some(hop)),
            Code::MemberFailing,
            [None, Some(5), None],
        ),
        (
            LegDown::ProxyFailing(ProxyFault::ConnectionClosed),
            Code::ProxyFailing,
            [None; 3],
        ),
        (
            LegDown::PoolFailing {
                member: "wg-6".into(),
                fault: ProxyFault::ConnectionClosed,
            },
            Code::PoolFailing,
            [None; 3],
        ),
        (LegDown::TakenDown, Code::TakenDown, [None; 3]),
        (
            LegDown::EgressTakenDown(4),
            Code::EgressTakenDown,
            [Some(4), None, None],
        ),
        (LegDown::RungsTakenDown, Code::RungsTakenDown, [None; 3]),
    ];
    for (cause, code, ids) in cases {
        let reasons = cause.reasons();
        let [reason] = reasons.as_slice() else {
            panic!("{cause}: one reason");
        };
        assert_eq!(reason.code, code);
        assert_eq!([reason.egress, reason.proxy, reason.pool], ids, "{cause}");
        assert_eq!(reason.message, cause.to_string());
    }

    let reason = failing(Some(FailingHop {
        proxy: 6,
        fault: ProxyFault::ConnectionClosed,
    }))
    .reasons()
    .remove(0);
    assert_eq!(reason.attempts, Some(3));
    let fault = reason.fault.expect("the hop that fails");
    assert_eq!(
        (fault.proxy, fault.fault),
        (Some(6), ProxyFault::ConnectionClosed)
    );
}

// A dial that ran out of time keeps no note of how long it waited, so none is
// sent; a proxy's own fault says it.
#[test]
fn only_a_known_wait_is_sent_as_seconds() {
    let dial = LegDown::dial(&DialError::Timeout {
        stage: weaver_tunnel::pipe::TimedOut::RouteLeg,
    });
    let fault = dial.reasons().remove(0).fault.expect("a fault");
    assert_eq!(fault.fault.code(), crate::proxies::ProxyFaultCode::TimedOut);
    assert!(fault.params().is_empty());

    let proxy = LegDown::ProxyFailing(ProxyFault::TimedOut { seconds: 12 });
    let fault = proxy.reasons().remove(0).fault.expect("a fault");
    assert_eq!(
        weaver_json::Value::Object(fault.params()),
        weaver_json::json!({ "seconds": 12 })
    );
}
