// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_core::proxies::network_metrics::i2p::{
    BootstrapTotals, Builds, Class, Diagnostics, Generation, Memory, MessageBytes, Reason,
    RelayCounters, Skipped, Snapshot, State, Usage,
};

pub(super) fn sample_i2p() -> Snapshot {
    let mut details = Diagnostics {
        generation: Generation(1),
        state: State::Ready,
        settings: Default::default(),
        inbound: false,
        outbound_only: true,
        known_routers: 101,
        current_routers: 99,
        tcp_links: 2,
        udp_links: 3,
        sent_bytes: 4,
        accepted_bytes: 5,
        discarded_bytes: 6,
        udp_resends: 7,
        udp_resend_bytes: 81,
        stream_resend_bytes: 99,
        tcp_framing_bytes: 82,
        udp_framing_bytes: 83,
        dropped_messages: 8,
        maintenance_wakeups: 9,
        selection_misses: 17,
        interfaces: [Some("en7".into()), None],
        relayed_tunnels: 10,
        relay: RelayCounters {
            accepted: 11,
            refused: 12,
            dropped: 13,
            received: 14,
            sent: 15,
        },
        streams: MessageBytes {
            queued: 16,
            received: 17,
            discarded: 84,
        },
        address_directory: MessageBytes {
            queued: 18,
            received: 19,
            discarded: 85,
        },
        tunnel_builds: MessageBytes {
            queued: 20,
            received: 21,
            discarded: 86,
        },
        direct_directory: MessageBytes {
            queued: 87,
            received: 88,
            discarded: 89,
        },
        upkeep: MessageBytes {
            queued: 90,
            received: 91,
            discarded: 92,
        },
        transit: MessageBytes {
            queued: 93,
            received: 94,
            discarded: 95,
        },
        unclassified: MessageBytes {
            queued: 96,
            received: 97,
            discarded: 98,
        },
        builds: Builds {
            attempted: 150,
            success: 23,
            timeout: 24,
            rejected: 25,
            other_errors: 26,
            consecutive_failures: 27,
            pending: 28,
            inbound: 29,
            outbound: 30,
        },
        source_issues: Default::default(),
        seed_passes: Default::default(),
        addresses: Default::default(),
        transports: Default::default(),
        bootstrap: BootstrapTotals {
            succeeded: 31,
            failed: 32,
            source_failures: 33,
            imported: 34,
            single_source: 1,
            skipped: Skipped {
                malformed: 35,
                network: 36,
                age: 37,
                name: 38,
                refused: 39,
            },
        },
        memory: Memory {
            classes: std::array::from_fn(|i| Usage {
                class: Class::ALL[i],
                used: 40 + i,
                limit: 60 + i,
                high_water: 50 + i,
                refusals: 70 + i as u64,
            }),
        },
    };
    details.settings.limits.links = 47;
    details.settings.udp_links = 115;
    details.settings.addresses = 12;
    details.settings.workers = 4;
    (details.state, Some(details))
}

fn samples(router: Option<&Snapshot>) -> Vec<String> {
    let snapshot = populated_metrics_snapshot();
    let block = manual_pause_block();
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.i2p = router;
    let rendered = metrics::render_prometheus_metrics_input(&input);
    assert_valid_prometheus_exposition(&rendered);
    rendered
        .lines()
        .filter_map(|line| line.strip_prefix("weaver_i2p_router_"))
        .map(str::to_owned)
        .collect()
}

const STATES: [&str; 10] = [
    "off",
    "idle",
    "bootstrapping",
    "connecting",
    "building",
    "ready",
    "degraded",
    "route_down",
    "blocked",
    "stopping",
];
const REASONS: [(Reason, &str); 7] = [
    (Reason::NeedsSources, "needs_sources"),
    (Reason::InvalidSources, "invalid_sources"),
    (Reason::BootstrapFailed, "bootstrap_failed"),
    (Reason::UnreadableIdentity, "unreadable_identity"),
    (Reason::NoTransport, "no_transport"),
    (Reason::Storage, "storage"),
    (Reason::RandomUnavailable, "random_unavailable"),
];

fn status(state: &str, reason: Option<&str>) -> Vec<String> {
    let mut expected = Vec::new();
    for name in STATES {
        expected.push(format!(
            r#"state{{state="{name}"}} {}"#,
            u8::from(state == name)
        ));
    }
    for (_, name) in REASONS {
        expected.push(format!(
            r#"blocked_reason{{reason="{name}"}} {}"#,
            u8::from(reason == Some(name))
        ));
    }
    expected
}

#[test]
fn no_runtime_or_no_generation_omits_unavailable_series() {
    assert!(samples(None).is_empty());
    for (state, name) in [
        (State::Off, "off"),
        (State::Idle, "idle"),
        (State::Bootstrapping, "bootstrapping"),
        (State::Connecting, "connecting"),
        (State::Building, "building"),
        (State::Degraded, "degraded"),
        (State::RouteDown, "route_down"),
        (State::Stopping, "stopping"),
    ] {
        assert_eq!(samples(Some(&(state, None))), status(name, None));
    }
    for (reason, name) in REASONS {
        assert_eq!(
            samples(Some(&(State::Blocked(reason), None))),
            status("blocked", Some(name))
        );
    }
}

#[test]
fn blocked_generation_keeps_zero_series_and_bootstrap_failures() {
    let mut router = sample_i2p();
    router.0 = State::Blocked(Reason::BootstrapFailed);
    let details = router.1.as_mut().unwrap();
    details.state = router.0;
    details.tcp_links = 0;
    details.bootstrap.succeeded = 0;
    let lines = samples(Some(&router));
    for expected in [
        r#"state{state="blocked"} 1"#,
        r#"blocked_reason{reason="bootstrap_failed"} 1"#,
        r#"links{transport="tcp"} 0"#,
        r#"bootstrap_attempts_total{result="success"} 0"#,
        r#"bootstrap_attempts_total{result="failed"} 32"#,
    ] {
        assert!(lines.iter().any(|line| line == expected), "{expected}");
    }
}

#[test]
fn every_router_sample_has_only_fixed_labels_and_aggregate_values() {
    // Compare the complete series, so any extra dimension or dynamic value fails.
    let mut expected = status("ready", None);
    expected.extend(
        r#"known_routers 101
current_routers 99
links{transport="tcp"} 2
links{transport="udp"} 3
link_limit{transport="tcp"} 47
link_limit{transport="udp"} 115
address_limit 12
workers 4
sent_bytes_total 4
accepted_bytes_total 5
discarded_bytes_total 6
udp_resends_total 7
udp_resend_bytes_total 81
stream_resend_bytes_total 99
framing_bytes_total{transport="tcp"} 82
framing_bytes_total{transport="udp"} 83
dropped_messages_total 8
maintenance_wakeups_total 9
relayed_tunnels 10
relay_requests_total{result="accepted"} 11
relay_requests_total{result="refused"} 12
relay_drops_total 13
relay_received_bytes_total 14
relay_sent_bytes_total 15
message_queued_bytes_total{purpose="streams"} 16
message_received_bytes_total{purpose="streams"} 17
message_discarded_bytes_total{purpose="streams"} 84
message_queued_bytes_total{purpose="address_directory"} 18
message_received_bytes_total{purpose="address_directory"} 19
message_discarded_bytes_total{purpose="address_directory"} 85
message_queued_bytes_total{purpose="tunnel_builds"} 20
message_received_bytes_total{purpose="tunnel_builds"} 21
message_discarded_bytes_total{purpose="tunnel_builds"} 86
message_queued_bytes_total{purpose="direct_directory"} 87
message_received_bytes_total{purpose="direct_directory"} 88
message_discarded_bytes_total{purpose="direct_directory"} 89
message_queued_bytes_total{purpose="upkeep"} 90
message_received_bytes_total{purpose="upkeep"} 91
message_discarded_bytes_total{purpose="upkeep"} 92
message_queued_bytes_total{purpose="relayed"} 93
message_received_bytes_total{purpose="relayed"} 94
message_discarded_bytes_total{purpose="relayed"} 95
message_queued_bytes_total{purpose="unclassified"} 96
message_received_bytes_total{purpose="unclassified"} 97
message_discarded_bytes_total{purpose="unclassified"} 98
path_selection_misses_total 17
tunnel_build_attempts_total 150
tunnel_builds_total{result="success"} 23
tunnel_builds_total{result="timeout"} 24
tunnel_builds_total{result="rejected"} 25
tunnel_builds_total{result="error"} 26
consecutive_build_failures 27
pending_builds 28
tunnels{direction="inbound"} 29
tunnels{direction="outbound"} 30
bootstrap_attempts_total{result="success"} 31
bootstrap_attempts_total{result="failed"} 32
bootstrap_source_failures_total 33
routers_imported_total 34
routers_skipped_total{reason="malformed"} 35
routers_skipped_total{reason="network"} 36
routers_skipped_total{reason="age"} 37
routers_skipped_total{reason="name"} 38
routers_skipped_total{reason="refused"} 39
single_source_imports_total 1"#
            .lines()
            .map(str::to_owned),
    );
    for (i, class) in [
        "control",
        "links",
        "streams",
        "sessions",
        "reassembly",
        "directory",
        "relay",
    ]
    .into_iter()
    .enumerate()
    {
        for (family, base) in [
            ("memory_bytes", 40),
            ("memory_high_water_bytes", 50),
            ("memory_limit_bytes", 60),
            ("memory_refusals_total", 70),
        ] {
            expected.push(format!(r#"{family}{{class="{class}"}} {}"#, base + i));
        }
    }
    let mut actual = samples(Some(&sample_i2p()));
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);
}

#[test]
fn the_limiting_interface_never_reaches_the_exporter() {
    let router = sample_i2p();
    let snapshot = populated_metrics_snapshot();
    let block = manual_pause_block();
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.i2p = Some(&router);
    let rendered = metrics::render_prometheus_metrics_input(&input);
    assert!(rendered.contains("weaver_i2p_router_"));
    assert!(!rendered.contains("en7"));
}
