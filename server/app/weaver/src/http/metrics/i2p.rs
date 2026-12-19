// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{catalog as f, encode::Encoder};
use weaver_server_core::proxies::network_metrics::i2p::{Class, Reason, Snapshot, State};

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
        _ => None,
    };
    indicator!(out, &f::I2P_BLOCKED_REASON, "reason", reason, {
        Reason::NeedsSources => "needs_sources",
        Reason::InvalidSources => "invalid_sources",
        Reason::BootstrapFailed => "bootstrap_failed",
        Reason::UnreadableIdentity => "unreadable_identity",
        Reason::NoTransport => "no_transport",
        Reason::Storage => "storage",
        Reason::RandomUnavailable => "random_unavailable",
    });

    let Some(d) = diagnostics else { return };
    out.sample(&f::I2P_KNOWN_ROUTERS, &[], d.known_routers);
    out.sample(&f::I2P_CURRENT_ROUTERS, &[], d.current_routers);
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
    out.sample(&f::I2P_UDP_RESENDS, &[], d.udp_resends);
    out.sample(&f::I2P_UDP_RESEND_BYTES, &[], d.udp_resend_bytes);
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
    out.sample(&f::I2P_DROPPED_MESSAGES, &[], d.dropped_messages);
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
        let class = match usage.class {
            Class::Control => "control",
            Class::Links => "links",
            Class::Streams => "streams",
            Class::Sessions => "sessions",
            Class::Reassembly => "reassembly",
            Class::Directory => "directory",
            Class::Relay => "relay",
        };
        let labels = [("class", class)];
        out.sample(&f::I2P_MEMORY_BYTES, &labels, usage.used);
        out.sample(&f::I2P_MEMORY_LIMIT_BYTES, &labels, usage.limit);
        out.sample(&f::I2P_MEMORY_HIGH_WATER_BYTES, &labels, usage.high_water);
        out.sample(&f::I2P_MEMORY_REFUSALS, &labels, usage.refusals);
    }
}
