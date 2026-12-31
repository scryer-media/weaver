// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{catalog as f, encode::Encoder};
use weaver_server_core::proxies::network_metrics::i2p::{
    Discard, DropReason, EXPIRY_SLOTS, FIRST_ANSWER_BOUNDS, FirstFragment, Reason, Snapshot,
    Ssu2Discard, State, VerifyFailures,
};

// Derive the full label set and the exhaustive match together. A new router
// variant must be given an explicit public spelling before it can be exported.
macro_rules! indicator {
    ($out:ident, $family:expr, $key:literal, $current:expr, { $($variant:pat => $label:literal),+ $(,)? }) => {{
        const ALL: &[&str] = &[$($label),+];
        let selected = $current.map(|value| match value { $($variant => $label),+ });
        for &label in ALL {
            $out.sample($family, &[($key, label)], u8::from(selected == Some(label)));
        }
    }};
}

// The built-in router has one active generation. All label values come from
// fixed vocabularies, including when startup fails before a generation exists.
pub(super) fn render(out: &mut Encoder, (state, diagnostics): &Snapshot) {
    indicator!(out, &f::I2P_STATE, "state", Some(*state), {
        State::Off => "off",
        State::Idle => "idle",
        State::Bootstrapping => "bootstrapping",
        State::Connecting => "connecting",
        State::Building => "building",
        State::Ready => "ready",
        State::Degraded => "degraded",
        State::RouteDown => "route_down",
        State::Blocked(_) => "blocked",
        State::Stopping => "stopping",
    });
    let reason = match *state {
        State::Blocked(reason) => Some(reason),
        State::Off
        | State::Idle
        | State::Bootstrapping
        | State::Connecting
        | State::Building
        | State::Ready
        | State::Degraded
        | State::RouteDown
        | State::Stopping => None,
    };
    indicator!(out, &f::I2P_BLOCKED_REASON, "reason", reason, {
        Reason::NeedsSources => "needs_sources",
        Reason::NeedsDns => "needs_dns",
        Reason::InvalidSources => "invalid_sources",
        Reason::BootstrapFailed => "bootstrap_failed",
        Reason::UnreadableIdentity => "unreadable_identity",
        Reason::NoTransport => "no_transport",
        Reason::Storage => "storage",
        Reason::RandomUnavailable => "random_unavailable",
        Reason::LocalRecord => "local_record",
    });

    let Some(d) = diagnostics else { return };
    out.sample(&f::I2P_KNOWN_ROUTERS, &[], d.known_routers);
    out.sample(&f::I2P_CURRENT_ROUTERS, &[], d.current_routers);
    out.sample(&f::I2P_FLOODFILLS, &[("window", "all")], d.floodfills);
    out.sample(
        &f::I2P_FLOODFILLS,
        &[("window", "current")],
        d.current_floodfills,
    );
    out.sample(
        &f::I2P_SELECTION_CUTOFF,
        &[("list", "hops")],
        d.hop_cutoff_ms / 1000,
    );
    out.sample(
        &f::I2P_SELECTION_CUTOFF,
        &[("list", "floodfills")],
        d.floodfill_cutoff_ms / 1000,
    );
    out.sample(&f::I2P_LINKS, &[("transport", "tcp")], d.tcp_links);
    out.sample(&f::I2P_LINKS, &[("transport", "udp")], d.udp_links);
    out.sample(
        &f::I2P_LINK_LIMIT,
        &[("transport", "tcp")],
        d.settings.limits.links,
    );
    out.sample(
        &f::I2P_LINK_LIMIT,
        &[("transport", "udp")],
        d.settings.udp_links,
    );
    out.sample(&f::I2P_ADDRESS_LIMIT, &[], d.settings.addresses);
    out.sample(&f::I2P_WORKERS, &[], d.settings.workers);
    out.sample(&f::I2P_SENT_BYTES, &[], d.sent_bytes);
    out.sample(&f::I2P_ACCEPTED_BYTES, &[], d.accepted_bytes);
    out.sample(&f::I2P_DISCARDED_BYTES, &[], d.discarded_bytes);
    for (kind, packets, bytes) in [
        (
            "handshake",
            d.udp_handshake_resends,
            d.udp_handshake_resend_bytes,
        ),
        (
            "data",
            d.udp_resends.saturating_sub(d.udp_handshake_resends),
            d.udp_resend_bytes
                .saturating_sub(d.udp_handshake_resend_bytes),
        ),
    ] {
        out.sample(&f::I2P_UDP_RESENDS, &[("kind", kind)], packets);
        out.sample(&f::I2P_UDP_RESEND_BYTES, &[("kind", kind)], bytes);
    }
    out.sample(&f::I2P_STREAM_RESEND_BYTES, &[], d.stream_resend_bytes);
    out.sample(
        &f::I2P_FRAMING_BYTES,
        &[("transport", "tcp")],
        d.tcp_framing_bytes,
    );
    out.sample(
        &f::I2P_FRAMING_BYTES,
        &[("transport", "udp")],
        d.udp_framing_bytes,
    );
    for reason in DropReason::ALL {
        let label = match reason {
            DropReason::FragmentExpired => "fragment_expired",
            DropReason::FragmentMemory => "fragment_memory",
            DropReason::FragmentTunnelLimit => "fragment_tunnel_limit",
            DropReason::FragmentInvalid => "fragment_invalid",
            DropReason::TunnelClosed => "tunnel_closed",
            DropReason::StalePath => "stale_path",
            DropReason::NoRoute => "no_route",
            DropReason::LaneFull => "lane_full",
            DropReason::NoLink => "no_link",
            DropReason::SealFailed => "seal_failed",
            DropReason::SendFailed => "send_failed",
        };
        out.sample(
            &f::I2P_DROPPED_MESSAGES,
            &[("reason", label)],
            d.drops.get(reason),
        );
    }
    for first in FirstFragment::ALL {
        let label = match first {
            FirstFragment::Missing => "missing",
            FirstFragment::Garlic => "garlic",
            FirstFragment::Data => "data",
            FirstFragment::DeliveryStatus => "delivery_status",
            FirstFragment::DatabaseStore => "database_store",
            FirstFragment::DatabaseLookup => "database_lookup",
            FirstFragment::DatabaseSearchReply => "database_search_reply",
            FirstFragment::TunnelBuild => "tunnel_build",
            FirstFragment::TunnelData => "tunnel_data",
            FirstFragment::TunnelGateway => "tunnel_gateway",
            FirstFragment::Other => "other",
        };
        out.sample(
            &f::I2P_FRAGMENT_EXPIRIES_BY_FIRST,
            &[("first", label)],
            d.fragment_expiries.first(first),
        );
    }
    const TUNNELS: [&str; EXPIRY_SLOTS] = [
        "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15",
        "other",
    ];
    for (slot, label) in TUNNELS.into_iter().enumerate() {
        out.sample(
            &f::I2P_FRAGMENT_EXPIRIES_BY_TUNNEL,
            &[("tunnel", label)],
            d.fragment_expiries.slot(slot),
        );
    }
    for reason in Ssu2Discard::ALL {
        let label = match reason {
            Ssu2Discard::Expired => "expired",
            Ssu2Discard::Displaced => "displaced",
            Ssu2Discard::Memory => "memory",
            Ssu2Discard::Invalid => "invalid",
            Ssu2Discard::SendShed => "send_shed",
            Ssu2Discard::SendExpired => "send_expired",
            Ssu2Discard::RetryExpired => "retry_expired",
            Ssu2Discard::RetriesExhausted => "retries_exhausted",
        };
        out.sample(
            &f::I2P_SSU2_FRAGMENT_DISCARDS,
            &[("reason", label)],
            d.ssu2_discards.get(reason),
        );
    }
    out.sample(&f::I2P_MAINTENANCE_WAKEUPS, &[], d.maintenance_wakeups);

    out.sample(&f::I2P_RELAYED_TUNNELS, &[], d.relayed_tunnels);
    out.sample(
        &f::I2P_RELAY_REQUESTS,
        &[("result", "accepted")],
        d.relay.accepted,
    );
    out.sample(
        &f::I2P_RELAY_REQUESTS,
        &[("result", "refused")],
        d.relay.refused,
    );
    out.sample(&f::I2P_RELAY_DROPS, &[], d.relay.dropped);
    out.sample(&f::I2P_RELAY_RECEIVED_BYTES, &[], d.relay.received);
    out.sample(&f::I2P_RELAY_SENT_BYTES, &[], d.relay.sent);

    for (purpose, bytes) in [
        ("streams", d.streams),
        ("address_directory", d.address_directory),
        ("tunnel_builds", d.tunnel_builds),
        ("direct_directory", d.direct_directory),
        ("upkeep", d.upkeep),
        ("relayed", d.transit),
        ("unclassified", d.unclassified),
    ] {
        let labels = [("purpose", purpose)];
        out.sample(&f::I2P_MESSAGE_QUEUED_BYTES, &labels, bytes.queued);
        out.sample(&f::I2P_MESSAGE_RECEIVED_BYTES, &labels, bytes.received);
        out.sample(&f::I2P_MESSAGE_DISCARDED_BYTES, &labels, bytes.discarded);
    }
    for reason in Discard::ALL {
        let label = match reason {
            Discard::Malformed => "malformed",
            Discard::Expired => "expired",
            Discard::UnknownTunnel => "unknown_tunnel",
            Discard::EndedTunnel => "ended_tunnel",
            Discard::NotForUs => "not_for_us",
            Discard::NoSession => "no_session",
            Discard::LateAnswer => "late_answer",
            Discard::LaterReply => "later_reply",
            Discard::SessionFailed => "session_failed",
            Discard::Replayed => "replayed",
            Discard::UnknownSender => "unknown_sender",
            Discard::LeaseSet => "lease_set",
            Discard::Unexpected => "unexpected",
            Discard::Reply => "reply",
            Discard::Build => "build",
            Discard::Busy => "busy",
            Discard::Stopped => "stopped",
        };
        let labels = [("reason", label)];
        out.sample(
            &f::I2P_UNCLASSIFIED_DISCARDS,
            &labels,
            d.discards.messages(reason),
        );
        out.sample(
            &f::I2P_UNCLASSIFIED_DISCARD_BYTES,
            &labels,
            d.discards.bytes(reason),
        );
    }

    let builds = &d.builds;
    out.sample(&f::I2P_PATH_SELECTION_MISSES, &[], d.selection_misses);
    out.sample(&f::I2P_TUNNEL_BUILD_ATTEMPTS, &[], builds.attempted);
    for (result, count) in [
        ("success", builds.success),
        ("timeout", builds.timeout),
        ("rejected", builds.rejected),
        ("error", builds.other_errors),
    ] {
        out.sample(&f::I2P_TUNNEL_BUILDS, &[("result", result)], count);
    }
    out.sample(
        &f::I2P_CONSECUTIVE_BUILD_FAILURES,
        &[],
        builds.consecutive_failures,
    );
    out.sample(&f::I2P_PENDING_BUILDS, &[], builds.pending);
    let refusals = &d.build_refusals;
    for (class, count) in [
        ("probabilistic", refusals.probabilistic),
        ("transient", refusals.transient),
        ("bandwidth", refusals.bandwidth),
        ("critical", refusals.critical),
    ] {
        out.sample(&f::I2P_BUILD_REFUSALS, &[("class", class)], count);
    }
    out.sample(&f::I2P_HOP_LEAVES, &[], d.leaves_started);
    out.sample(&f::I2P_HOPS_ON_LEAVE, &[], d.on_leave);
    let leases = &d.lease_sets;
    for (result, count) in [
        ("sent", leases.queries_sent),
        ("found", leases.found),
        ("not_found", leases.not_found),
        ("invalid", leases.invalid),
        ("unsupported", leases.unsupported),
        ("timed_out", leases.timed_out),
        ("given_up", leases.lookups_failed),
    ] {
        out.sample(&f::I2P_LEASE_SET_LOOKUPS, &[("result", result)], count);
    }
    for (result, count) in [
        ("sent", leases.publishes_sent),
        ("confirmed", leases.publishes_confirmed),
        ("unconfirmed", leases.publishes_unconfirmed),
        ("verified", leases.verified),
        ("verify_failed", leases.verify_failed.total()),
    ] {
        out.sample(&f::I2P_LEASE_SET_PUBLISHES, &[("result", result)], count);
    }
    let VerifyFailures {
        not_found,
        unanswered,
        different,
    } = leases.verify_failed;
    for (cause, count) in [
        ("not_found", not_found),
        ("unanswered", unanswered),
        ("different", different),
    ] {
        out.sample(
            &f::I2P_LEASE_SET_VERIFY_FAILURES,
            &[("cause", cause)],
            count,
        );
    }
    let streams = &d.stream_events;
    out.sample(&f::I2P_STREAMS_OPENED, &[], streams.opened);
    out.sample(&f::I2P_STREAM_OPENS_ANSWERED, &[], streams.answered);
    for (result, count) in [
        ("accepted", streams.incoming_accepted),
        ("refused", streams.incoming_refused),
    ] {
        out.sample(&f::I2P_STREAM_INCOMING, &[("result", result)], count);
    }
    out.sample(&f::I2P_STREAM_SYN_RESENDS, &[], streams.syn_resends);
    out.histogram(
        &f::I2P_STREAM_FIRST_ANSWER,
        &[],
        &FIRST_ANSWER_BOUNDS,
        &streams.first_answer,
        streams.first_answer_ms as f64 / 1000.0,
        streams.first_answer.iter().sum(),
    );
    out.sample(&f::I2P_STREAM_OPEN_TIMEOUTS, &[], streams.open_timeouts);
    for (direction, count) in [
        ("sent", streams.resets_sent),
        ("received", streams.resets_received),
    ] {
        out.sample(&f::I2P_STREAM_RESETS, &[("direction", direction)], count);
    }
    out.sample(&f::I2P_STREAM_CLOSES_AT_ZERO, &[], streams.closes_at_zero);
    for (after_syn, count) in [
        ("false", streams.abandoned_before_syn),
        ("true", streams.abandoned_after_syn),
    ] {
        out.sample(
            &f::I2P_STREAM_DIALS_ABANDONED,
            &[("after_syn", after_syn)],
            count,
        );
    }
    out.sample(&f::I2P_STREAM_ACK_REQUESTS, &[], streams.ack_requests);
    out.sample(&f::I2P_STREAM_TIMEOUTS_UNDONE, &[], streams.timeouts_undone);
    out.sample(&f::I2P_STREAM_STANDALONE_ACKS, &[], streams.standalone_acks);
    out.sample(&f::I2P_TUNNELS, &[("direction", "inbound")], builds.inbound);
    out.sample(
        &f::I2P_TUNNELS,
        &[("direction", "outbound")],
        builds.outbound,
    );

    let seeds = &d.bootstrap;
    out.sample(
        &f::I2P_BOOTSTRAP_ATTEMPTS,
        &[("result", "success")],
        seeds.succeeded,
    );
    out.sample(
        &f::I2P_BOOTSTRAP_ATTEMPTS,
        &[("result", "failed")],
        seeds.failed,
    );
    out.sample(
        &f::I2P_BOOTSTRAP_SOURCE_FAILURES,
        &[],
        seeds.source_failures,
    );
    out.sample(&f::I2P_ROUTERS_IMPORTED, &[], seeds.imported);
    let skipped = seeds.skipped;
    for (reason, count) in [
        ("malformed", skipped.malformed),
        ("network", skipped.network),
        ("age", skipped.age),
        ("name", skipped.name),
        ("refused", skipped.refused),
    ] {
        out.sample(&f::I2P_ROUTERS_SKIPPED, &[("reason", reason)], count);
    }
    out.sample(&f::I2P_SINGLE_SOURCE_IMPORTS, &[], seeds.single_source);

    for usage in &d.memory.classes {
        let labels = [("class", super::i2p_events::class(usage.class))];
        out.sample(&f::I2P_MEMORY_BYTES, &labels, usage.used);
        out.sample(&f::I2P_MEMORY_LIMIT_BYTES, &labels, usage.limit);
        out.sample(&f::I2P_MEMORY_HIGH_WATER_BYTES, &labels, usage.high_water);
        out.sample(&f::I2P_MEMORY_REFUSALS, &labels, usage.refusals);
    }
}
