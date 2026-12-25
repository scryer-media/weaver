// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_core::proxies::network_metrics::i2p::{
    BootstrapTotals, BuildRefusals, Builds, Class, Diagnostics, Discards, Drops, FragmentExpiries,
    Generation, LeaseSets, Memory, MessageBytes, Reason, RelayCounters, Skipped, Snapshot,
    Ssu2Discards, State, StreamEvents, Usage, VerifyFailures,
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
        floodfills: 61,
        current_floodfills: 58,
        hop_cutoff_ms: 1_700_000_000_999,
        floodfill_cutoff_ms: 1_700_000_500_000,
        tcp_links: 2,
        udp_links: 3,
        sent_bytes: 4,
        accepted_bytes: 5,
        discarded_bytes: 6,
        udp_resends: 7,
        udp_resend_bytes: 81,
        udp_handshake_resends: 3,
        udp_handshake_resend_bytes: 21,
        stream_resend_bytes: 99,
        tcp_framing_bytes: 82,
        udp_framing_bytes: 83,
        dropped_messages: 8,
        drops: Drops::from([201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211]),
        ssu2_discards: Ssu2Discards::from([441, 442, 443, 444, 445, 446, 447, 448]),
        fragment_expiries: FragmentExpiries::from((
            std::array::from_fn(|i| 401 + i as u64),
            std::array::from_fn(|i| 421 + i as u64),
        )),
        build_refusals: BuildRefusals {
            probabilistic: 231,
            transient: 232,
            bandwidth: 233,
            critical: 234,
        },
        leaves_started: 235,
        on_leave: 236,
        lease_sets: LeaseSets {
            queries_sent: 241,
            found: 242,
            not_found: 243,
            invalid: 244,
            unsupported: 240,
            timed_out: 245,
            lookups_failed: 246,
            cached_misses: 0,
            publishes_sent: 247,
            publishes_confirmed: 248,
            publishes_unconfirmed: 249,
            verified: 237,
            verify_failed: VerifyFailures {
                not_found: 230,
                unanswered: 5,
                different: 3,
            },
        },
        stream_events: StreamEvents {
            opened: 251,
            answered: 252,
            incoming_accepted: 253,
            incoming_refused: 254,
            syn_resends: 255,
            open_timeouts: 256,
            resets_sent: 257,
            resets_received: 258,
            closes_at_zero: 259,
            abandoned_before_syn: 260,
            abandoned_after_syn: 261,
            ack_requests: 262,
            timeouts_undone: 263,
            standalone_acks: 264,
            first_answer: [1, 2, 3, 4, 5, 6, 7, 8],
            first_answer_ms: 2500,
        },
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
        discards: Discards::from([
            std::array::from_fn(|i| 301 + i as u64),
            std::array::from_fn(|i| 321 + i as u64),
        ]),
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
const REASONS: [(Reason, &str); 8] = [
    (Reason::NeedsSources, "needs_sources"),
    (Reason::InvalidSources, "invalid_sources"),
    (Reason::BootstrapFailed, "bootstrap_failed"),
    (Reason::UnreadableIdentity, "unreadable_identity"),
    (Reason::NoTransport, "no_transport"),
    (Reason::Storage, "storage"),
    (Reason::RandomUnavailable, "random_unavailable"),
    (Reason::LocalRecord, "local_record"),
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
floodfills{window="all"} 61
floodfills{window="current"} 58
selection_cutoff_seconds{list="hops"} 1700000000
selection_cutoff_seconds{list="floodfills"} 1700000500
links{transport="tcp"} 2
links{transport="udp"} 3
link_limit{transport="tcp"} 47
link_limit{transport="udp"} 115
address_limit 12
workers 4
sent_bytes_total 4
accepted_bytes_total 5
discarded_bytes_total 6
udp_resends_total{kind="handshake"} 3
udp_resends_total{kind="data"} 4
udp_resend_bytes_total{kind="handshake"} 21
udp_resend_bytes_total{kind="data"} 60
stream_resend_bytes_total 99
framing_bytes_total{transport="tcp"} 82
framing_bytes_total{transport="udp"} 83
dropped_messages_total{reason="fragment_expired"} 201
dropped_messages_total{reason="fragment_memory"} 202
dropped_messages_total{reason="fragment_tunnel_limit"} 203
dropped_messages_total{reason="fragment_invalid"} 204
dropped_messages_total{reason="tunnel_closed"} 205
dropped_messages_total{reason="stale_path"} 206
dropped_messages_total{reason="no_route"} 207
dropped_messages_total{reason="lane_full"} 208
dropped_messages_total{reason="no_link"} 209
dropped_messages_total{reason="seal_failed"} 210
dropped_messages_total{reason="send_failed"} 211
fragment_expiries_by_first_total{first="missing"} 401
fragment_expiries_by_first_total{first="garlic"} 402
fragment_expiries_by_first_total{first="data"} 403
fragment_expiries_by_first_total{first="delivery_status"} 404
fragment_expiries_by_first_total{first="database_store"} 405
fragment_expiries_by_first_total{first="database_lookup"} 406
fragment_expiries_by_first_total{first="database_search_reply"} 407
fragment_expiries_by_first_total{first="tunnel_build"} 408
fragment_expiries_by_first_total{first="tunnel_data"} 409
fragment_expiries_by_first_total{first="tunnel_gateway"} 410
fragment_expiries_by_first_total{first="other"} 411
fragment_expiries_by_tunnel_total{tunnel="0"} 421
fragment_expiries_by_tunnel_total{tunnel="1"} 422
fragment_expiries_by_tunnel_total{tunnel="2"} 423
fragment_expiries_by_tunnel_total{tunnel="3"} 424
fragment_expiries_by_tunnel_total{tunnel="4"} 425
fragment_expiries_by_tunnel_total{tunnel="5"} 426
fragment_expiries_by_tunnel_total{tunnel="6"} 427
fragment_expiries_by_tunnel_total{tunnel="7"} 428
fragment_expiries_by_tunnel_total{tunnel="8"} 429
fragment_expiries_by_tunnel_total{tunnel="9"} 430
fragment_expiries_by_tunnel_total{tunnel="10"} 431
fragment_expiries_by_tunnel_total{tunnel="11"} 432
fragment_expiries_by_tunnel_total{tunnel="12"} 433
fragment_expiries_by_tunnel_total{tunnel="13"} 434
fragment_expiries_by_tunnel_total{tunnel="14"} 435
fragment_expiries_by_tunnel_total{tunnel="15"} 436
fragment_expiries_by_tunnel_total{tunnel="other"} 437
ssu2_fragment_discards_total{reason="expired"} 441
ssu2_fragment_discards_total{reason="displaced"} 442
ssu2_fragment_discards_total{reason="memory"} 443
ssu2_fragment_discards_total{reason="invalid"} 444
ssu2_fragment_discards_total{reason="send_shed"} 445
ssu2_fragment_discards_total{reason="send_expired"} 446
ssu2_fragment_discards_total{reason="retry_expired"} 447
ssu2_fragment_discards_total{reason="retries_exhausted"} 448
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
unclassified_discards_total{reason="malformed"} 301
unclassified_discard_bytes_total{reason="malformed"} 321
unclassified_discards_total{reason="expired"} 302
unclassified_discard_bytes_total{reason="expired"} 322
unclassified_discards_total{reason="unknown_tunnel"} 303
unclassified_discard_bytes_total{reason="unknown_tunnel"} 323
unclassified_discards_total{reason="ended_tunnel"} 304
unclassified_discard_bytes_total{reason="ended_tunnel"} 324
unclassified_discards_total{reason="not_for_us"} 305
unclassified_discard_bytes_total{reason="not_for_us"} 325
unclassified_discards_total{reason="no_session"} 306
unclassified_discard_bytes_total{reason="no_session"} 326
unclassified_discards_total{reason="late_answer"} 307
unclassified_discard_bytes_total{reason="late_answer"} 327
unclassified_discards_total{reason="later_reply"} 308
unclassified_discard_bytes_total{reason="later_reply"} 328
unclassified_discards_total{reason="session_failed"} 309
unclassified_discard_bytes_total{reason="session_failed"} 329
unclassified_discards_total{reason="replayed"} 310
unclassified_discard_bytes_total{reason="replayed"} 330
unclassified_discards_total{reason="unknown_sender"} 311
unclassified_discard_bytes_total{reason="unknown_sender"} 331
unclassified_discards_total{reason="lease_set"} 312
unclassified_discard_bytes_total{reason="lease_set"} 332
unclassified_discards_total{reason="unexpected"} 313
unclassified_discard_bytes_total{reason="unexpected"} 333
unclassified_discards_total{reason="reply"} 314
unclassified_discard_bytes_total{reason="reply"} 334
unclassified_discards_total{reason="build"} 315
unclassified_discard_bytes_total{reason="build"} 335
unclassified_discards_total{reason="busy"} 316
unclassified_discard_bytes_total{reason="busy"} 336
unclassified_discards_total{reason="stopped"} 317
unclassified_discard_bytes_total{reason="stopped"} 337
path_selection_misses_total 17
tunnel_build_attempts_total 150
tunnel_builds_total{result="success"} 23
tunnel_builds_total{result="timeout"} 24
tunnel_builds_total{result="rejected"} 25
tunnel_builds_total{result="error"} 26
consecutive_build_failures 27
pending_builds 28
build_refusals_total{class="probabilistic"} 231
build_refusals_total{class="transient"} 232
build_refusals_total{class="bandwidth"} 233
build_refusals_total{class="critical"} 234
hop_leaves_total 235
hops_on_leave 236
lease_set_lookups_total{result="sent"} 241
lease_set_lookups_total{result="found"} 242
lease_set_lookups_total{result="not_found"} 243
lease_set_lookups_total{result="invalid"} 244
lease_set_lookups_total{result="unsupported"} 240
lease_set_lookups_total{result="timed_out"} 245
lease_set_lookups_total{result="given_up"} 246
lease_set_publishes_total{result="sent"} 247
lease_set_publishes_total{result="confirmed"} 248
lease_set_publishes_total{result="unconfirmed"} 249
lease_set_publishes_total{result="verified"} 237
lease_set_publishes_total{result="verify_failed"} 238
lease_set_verify_failures_total{cause="not_found"} 230
lease_set_verify_failures_total{cause="unanswered"} 5
lease_set_verify_failures_total{cause="different"} 3
streams_opened_total 251
stream_opens_answered_total 252
stream_incoming_total{result="accepted"} 253
stream_incoming_total{result="refused"} 254
stream_syn_resends_total 255
stream_first_answer_seconds_bucket{le="0.5"} 1
stream_first_answer_seconds_bucket{le="1"} 3
stream_first_answer_seconds_bucket{le="2"} 6
stream_first_answer_seconds_bucket{le="4"} 10
stream_first_answer_seconds_bucket{le="8"} 15
stream_first_answer_seconds_bucket{le="16"} 21
stream_first_answer_seconds_bucket{le="32"} 28
stream_first_answer_seconds_bucket{le="+Inf"} 36
stream_first_answer_seconds_sum 2.5
stream_first_answer_seconds_count 36
stream_open_timeouts_total 256
stream_resets_total{direction="sent"} 257
stream_resets_total{direction="received"} 258
stream_closes_at_zero_total 259
stream_dials_abandoned_total{after_syn="false"} 260
stream_dials_abandoned_total{after_syn="true"} 261
stream_ack_requests_total 262
stream_timeouts_undone_total 263
stream_standalone_acks_total 264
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
