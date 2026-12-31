// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The built-in router's events, as the host counted them. Each label value
// is spelled by one exhaustive match, so a new event variant cannot be
// exported until it has a public spelling. Every series is written, zero
// or not, so the set of series never depends on what happened.

use super::{catalog as f, encode::Encoder};
use std::sync::Arc;
use weaver_server_core::proxies::network_metrics::i2p::events::{
    ASKED_BOUNDS, AckMove, Admission, Attempt, Built, Class, DURATION_BOUNDS_MS, Decline, Dial,
    DialEnd, Direction, Events, Garlic, Histogram, IssueReason, Label, LeaseRefusal, LeaseSetType,
    LeaseSource, LinkError, Lookup, LookupEnd, LookupKind, LossRule, Missed, MoveCause, Near,
    OpenFailure, Pass, PathChange, PathHalf, Pool, RecordSource, Refusal, Removal, ResetCause,
    Role, RouteFault, SIZE_BOUNDS_BYTES, SendLimit, SessionPhase, Side, Signal, Stall, StreamEnd,
    Termination, Transport, Trigger, admissions, build_results, dial_results, garlic_events,
    lookup_results, tunnel_tests,
};

pub(super) fn transport(value: Transport) -> &'static str {
    match value {
        Transport::Ntcp2 => "ntcp2",
        Transport::Ssu2 => "ssu2",
    }
}

pub(super) fn attempt(value: Attempt) -> &'static str {
    match value {
        Attempt::First => "first",
        Attempt::Fallback => "fallback",
    }
}

pub(super) fn termination(value: Termination) -> &'static str {
    match value {
        Termination::Normal => "terminated_normal",
        Termination::Received => "terminated_received",
        Termination::Idle => "terminated_idle",
        Termination::Shutdown => "terminated_shutdown",
        Termination::DataAead => "terminated_data_aead",
        Termination::Options => "terminated_options",
        Termination::SignatureType => "terminated_signature_type",
        Termination::ClockSkew => "terminated_clock_skew",
        Termination::Padding => "terminated_padding",
        Termination::Framing => "terminated_framing",
        Termination::Payload => "terminated_payload",
        Termination::Request => "terminated_request",
        Termination::Created => "terminated_created",
        Termination::Confirmed => "terminated_confirmed",
        Termination::Timeout => "terminated_timeout",
        Termination::RecordSignature => "terminated_record_signature",
        Termination::StaticKey => "terminated_static_key",
        Termination::Banned => "terminated_banned",
        Termination::Token => "terminated_token",
        Termination::Limits => "terminated_limits",
        Termination::Version => "terminated_version",
        Termination::Network => "terminated_network",
        Termination::Replaced => "terminated_replaced",
        Termination::Unknown(_) => "terminated_unknown",
    }
}

pub(super) fn link_error(value: LinkError) -> &'static str {
    match value {
        LinkError::Route(fault) => route_fault(fault),
        LinkError::Address => "address",
        LinkError::Busy => "busy",
        LinkError::Worker => "worker",
        LinkError::Budget => "budget",
        LinkError::Expired => "expired",
        LinkError::Closed => "closed",
        LinkError::Io => "io",
        LinkError::Limits => "limits",
        LinkError::Signature => "signature",
        LinkError::Identity => "identity",
        LinkError::Network => "network",
        LinkError::Date => "date",
        LinkError::Replay => "replay",
        LinkError::EarlyData => "early_data",
        LinkError::Handshake => "handshake",
        LinkError::Frame => "frame",
        LinkError::Send => "send",
        LinkError::Packet => "packet",
        LinkError::Full => "full",
        LinkError::Negotiation => "negotiation",
        LinkError::Data => "data",
        LinkError::Unstarted => "unstarted",
        LinkError::Introduction => "introduction",
        LinkError::Idle => "idle",
        LinkError::Replaced => "replaced",
        LinkError::Shutdown => "shutdown",
        LinkError::Terminated(reason) => termination(reason),
    }
}

pub(super) fn route_fault(value: RouteFault) -> &'static str {
    match value {
        RouteFault::Down => "route_down",
        RouteFault::Refused => "route_refused",
        RouteFault::Ledger => "route_ledger",
        RouteFault::Capacity => "route_capacity",
        RouteFault::NoPath => "route_no_path",
        RouteFault::Egress => "route_egress",
        RouteFault::Proxy => "route_proxy",
        RouteFault::ProxyRefused => "route_proxy_refused",
        RouteFault::PeerRefused => "route_peer_refused",
        RouteFault::PeerUnreachable => "route_peer_unreachable",
        RouteFault::TimedOut => "route_timed_out",
        RouteFault::InUse => "route_in_use",
        RouteFault::Inbound => "route_inbound",
        RouteFault::Unbound => "route_unbound",
    }
}

pub(super) fn dial(value: Dial) -> &'static str {
    match value {
        Dial::Linked => "linked",
        Dial::Failed(error) => link_error(error),
    }
}

pub(super) fn lookup_kind(value: LookupKind) -> &'static str {
    match value {
        LookupKind::Router => "router",
        LookupKind::Exploratory => "exploratory",
    }
}

pub(super) fn refusal(value: Refusal) -> &'static str {
    match value {
        Refusal::Record => "refused_record",
        Refusal::Network => "refused_network",
        Refusal::Date => "refused_date",
        Refusal::Full => "refused_full",
        Refusal::Budget => "refused_budget",
        Refusal::Unsolicited => "refused_unsolicited",
        Refusal::Unavailable => "refused_unavailable",
    }
}

pub(super) fn lookup(value: Lookup) -> &'static str {
    match value {
        Lookup::Found => "found",
        Lookup::Referred => "referred",
        Lookup::TimedOut => "timed_out",
        Lookup::Refused(reason) => refusal(reason),
    }
}

pub(super) fn record_source(value: RecordSource) -> &'static str {
    match value {
        RecordSource::Direct => "direct",
        RecordSource::Lookup => "lookup",
        RecordSource::Reseed => "reseed",
    }
}

pub(super) fn admission(value: Admission) -> &'static str {
    match value {
        Admission::Added => "added",
        Admission::Unchanged => "unchanged",
        Admission::Refused(reason) => refusal(reason),
    }
}

pub(super) fn direction(value: Direction) -> &'static str {
    match value {
        Direction::Inbound => "inbound",
        Direction::Outbound => "outbound",
    }
}

pub(super) fn pool(value: Pool) -> &'static str {
    match value {
        Pool::Exploratory => "exploratory",
        Pool::Client => "client",
    }
}

pub(super) fn near(value: Near) -> &'static str {
    match value {
        Near::Linked(Transport::Ntcp2) => "linked_ntcp2",
        Near::Linked(Transport::Ssu2) => "linked_ssu2",
        Near::Dialled => "dialled",
    }
}

pub(super) fn built(value: Built) -> &'static str {
    match value {
        Built::Built => "built",
        Built::Unanswered => "unanswered",
        Built::Refused { at: _, class } => match class {
            Decline::Probabilistic => "refused_probabilistic",
            Decline::Transient => "refused_transient",
            Decline::Bandwidth => "refused_bandwidth",
            Decline::Critical => "refused_critical",
        },
    }
}

pub(super) fn pass(value: Pass) -> &'static str {
    match value {
        Pass::Imported => "imported",
        Pass::Failed => "failed",
    }
}

pub(super) fn issue(value: IssueReason) -> &'static str {
    match value {
        IssueReason::UnknownSource => "unknown_source",
        IssueReason::RouteDown => "route_down",
        IssueReason::Name => "name",
        IssueReason::NoSuchName => "no_such_name",
        IssueReason::NoAddress => "no_address",
        IssueReason::LookupTimedOut => "lookup_timed_out",
        IssueReason::NotValidated => "not_validated",
        IssueReason::AddressRefused => "address_refused",
        IssueReason::AddressFamily => "address_family",
        IssueReason::Connect => "connect",
        IssueReason::Certificate => "certificate",
        IssueReason::Status => "status",
        IssueReason::Redirected => "redirected",
        IssueReason::TooLarge => "too_large",
        IssueReason::Read => "read",
        IssueReason::Expired => "expired",
        IssueReason::Stale => "stale",
        IssueReason::WrongSigner => "wrong_signer",
        IssueReason::InvalidEnvelope => "invalid_envelope",
        IssueReason::InvalidArchive => "invalid_archive",
        IssueReason::Limit => "limit",
        IssueReason::Empty => "empty",
        IssueReason::Duplicate => "duplicate",
    }
}

pub(super) fn side(value: Side) -> &'static str {
    match value {
        Side::Local => "local",
        Side::Remote => "remote",
    }
}

pub(super) fn garlic(value: Garlic) -> &'static str {
    match value {
        Garlic::Opened { by: Side::Local } => "opened_local",
        Garlic::Opened { by: Side::Remote } => "opened_remote",
        Garlic::Established {
            by: Side::Local,
            ms: _,
        } => "established_local",
        Garlic::Established {
            by: Side::Remote,
            ms: _,
        } => "established_remote",
        Garlic::Restarted => "restarted",
        Garlic::Exhausted => "tags_exhausted",
        Garlic::Terminated => "terminated",
        Garlic::Displaced => "displaced",
        Garlic::StepDeferred => "step_deferred",
        Garlic::Expired { phase } => match phase {
            SessionPhase::Opening => "expired_opening",
            SessionPhase::Answering => "expired_answering",
            SessionPhase::Active => "expired_active",
        },
        Garlic::Stalled { cause } => match cause {
            Stall::Unanswered => "stalled_unanswered",
            Stall::Unreadable => "stalled_unreadable",
        },
    }
}

pub(super) fn trigger(value: Trigger) -> &'static str {
    match value {
        Trigger::Paths => "paths",
        Trigger::Unconfirmed => "unconfirmed",
        Trigger::VerifyFailed => "verify_failed",
    }
}

pub(super) fn lease_source(value: LeaseSource) -> &'static str {
    match value {
        LeaseSource::Garlic => "garlic",
        LeaseSource::Lookup => "lookup",
    }
}

fn lease_refusal(value: LeaseRefusal) -> &'static str {
    match value {
        LeaseRefusal::Keys => "refused_keys",
        LeaseRefusal::Invalid => "refused_invalid",
        LeaseRefusal::Expired => "refused_expired",
        LeaseRefusal::Format(kind) => match kind {
            LeaseSetType::Original => "refused_type_original",
            LeaseSetType::LeaseSet2 => "refused_type_leaseset2",
            LeaseSetType::Encrypted => "refused_type_encrypted",
            LeaseSetType::Meta => "refused_type_meta",
            LeaseSetType::Unknown(_) => "refused_type_unknown",
        },
    }
}

pub(super) fn lookup_end(value: LookupEnd) -> &'static str {
    match value {
        LookupEnd::Found => "found",
        LookupEnd::Missed(Missed::NotFound) => "not_found",
        LookupEnd::Missed(Missed::NoReply) => "no_reply",
        LookupEnd::Missed(Missed::Refused(refusal)) => lease_refusal(refusal),
        LookupEnd::NoTunnels => "no_tunnels",
        LookupEnd::Cached(_) => "cached",
    }
}

pub(super) fn tunnel_test(value: Option<Direction>) -> &'static str {
    match value {
        None => "passed",
        Some(Direction::Inbound) => "missed_inbound",
        Some(Direction::Outbound) => "missed_outbound",
    }
}

pub(super) fn removal(value: Removal) -> &'static str {
    match value {
        Removal::TestFailed => "test_failed",
        Removal::Surplus => "surplus",
    }
}

pub(super) fn class(value: Class) -> &'static str {
    match value {
        Class::Control => "control",
        Class::Links => "links",
        Class::Streams => "streams",
        Class::Sessions => "sessions",
        Class::Reassembly => "reassembly",
        Class::Directory => "directory",
        Class::Relay => "relay",
    }
}

pub(super) fn open_failure(value: OpenFailure) -> &'static str {
    match value {
        OpenFailure::TimedOut => "timed_out",
        OpenFailure::Reset => "reset",
        OpenFailure::Abandoned => "abandoned",
        OpenFailure::Invalid => "invalid",
    }
}

pub(super) fn dial_end(value: DialEnd) -> &'static str {
    match value {
        DialEnd::Opened => "opened",
        DialEnd::Full => "full",
        DialEnd::Sessions => "sessions",
        DialEnd::Lease => "lease",
        DialEnd::Refused => "refused",
        DialEnd::NoReply => "no_reply",
        DialEnd::Unanswered => "unanswered",
        DialEnd::Left => "left",
    }
}

pub(super) fn reset_cause(value: ResetCause) -> &'static str {
    match value {
        ResetCause::Refused => "refused",
        ResetCause::Abandoned => "abandoned",
        ResetCause::Unaccepted => "unaccepted",
        ResetCause::ListenerClosed => "listener_closed",
    }
}

pub(super) fn stream_end(value: StreamEnd) -> &'static str {
    match value {
        StreamEnd::Closed => "closed",
        StreamEnd::Reset => "reset",
        StreamEnd::Aborted => "aborted",
        StreamEnd::Idle => "idle",
        StreamEnd::TimedOut => "timed_out",
        StreamEnd::Invalid => "invalid",
    }
}

pub(super) fn loss_rule(value: LossRule) -> &'static str {
    match value {
        LossRule::Time => "time",
        LossRule::Tail => "tail",
    }
}

pub(super) fn path_half(value: PathHalf) -> &'static str {
    match value {
        PathHalf::Local => "local",
        PathHalf::Remote => "remote",
        PathHalf::Both => "both",
    }
}

pub(super) fn move_cause(value: MoveCause) -> &'static str {
    match value {
        MoveCause::Timeout => "timeout",
        MoveCause::Stalled => "stalled",
        MoveCause::Spread => "spread",
        MoveCause::Gone => "gone",
    }
}

pub(super) fn ack_move(value: AckMove) -> &'static str {
    match value {
        AckMove::Last => "last",
        AckMove::Earlier => "earlier",
    }
}

pub(super) fn send_limit(value: SendLimit) -> &'static str {
    match value {
        SendLimit::App => "app",
        SendLimit::Opening => "opening",
        SendLimit::Choke => "choke",
        SendLimit::Window => "window",
        SendLimit::Ring => "ring",
        SendLimit::Path => "path",
        SendLimit::Receipts => "receipts",
        SendLimit::Local => "local",
        SendLimit::Lease => "lease",
        SendLimit::Tied => "tied",
        SendLimit::Probe => "probe",
        SendLimit::Sending => "sending",
    }
}

pub(super) fn path_change(value: PathChange) -> &'static str {
    match value {
        PathChange::Chosen => "chosen",
        PathChange::Left => "left",
    }
}

pub(super) fn signal(value: Signal) -> &'static str {
    match value {
        Signal::ChokeSent => "choke_sent",
        Signal::ChokeReceived => "choke_received",
        Signal::Timeout => "timeout",
        Signal::TailProbe => "tail_probe",
        Signal::BlackoutEntered => "blackout_entered",
        Signal::BlackoutLeft => "blackout_left",
        Signal::PathWithdrawn => "path_withdrawn",
    }
}

const SIZE_BOUNDS: [f64; SIZE_BOUNDS_BYTES.len()] = {
    let mut out = [0.0; SIZE_BOUNDS_BYTES.len()];
    let mut i = 0;
    while i < out.len() {
        out[i] = SIZE_BOUNDS_BYTES[i] as f64;
        i += 1;
    }
    out
};

const ASKED: [f64; ASKED_BOUNDS.len()] = {
    let mut out = [0.0; ASKED_BOUNDS.len()];
    let mut i = 0;
    while i < out.len() {
        out[i] = ASKED_BOUNDS[i] as f64;
        i += 1;
    }
    out
};

const BOUNDS_SECONDS: [f64; DURATION_BOUNDS_MS.len()] = {
    let mut out = [0.0; DURATION_BOUNDS_MS.len()];
    let mut i = 0;
    while i < out.len() {
        out[i] = DURATION_BOUNDS_MS[i] as f64 / 1000.0;
        i += 1;
    }
    out
};

fn histogram(
    out: &mut Encoder,
    family: &'static super::encode::MetricFamily,
    labels: &[(&str, &str)],
    h: Histogram,
) {
    out.histogram(
        family,
        labels,
        &BOUNDS_SECONDS,
        &h.buckets,
        h.sum_ms as f64 / 1000.0,
        h.count(),
    );
}

/// Every family [`render_events`] writes.
#[cfg(test)]
static FAMILIES: [&super::encode::MetricFamily; 45] = [
    &f::I2P_DIALS_STARTED,
    &f::I2P_DIALS,
    &f::I2P_DIAL_DURATION,
    &f::I2P_LINKS_ENDED,
    &f::I2P_NETDB_LOOKUPS_SENT,
    &f::I2P_NETDB_LOOKUPS,
    &f::I2P_NETDB_LOOKUP_DURATION,
    &f::I2P_NETDB_RECORDS,
    &f::I2P_BUILDS,
    &f::I2P_BUILD_DURATION,
    &f::I2P_RESEED_SOURCE_FAILURES,
    &f::I2P_RESEED_PASSES,
    &f::I2P_RESEED_IMPORTED,
    &f::I2P_GARLIC_OPENED,
    &f::I2P_GARLIC_ESTABLISH_DURATION,
    &f::I2P_GARLIC_EVENTS,
    &f::I2P_LEASE_SET_PUBLICATIONS,
    &f::I2P_LEASE_SET_CONFIRM_DURATION,
    &f::I2P_LEASE_SET_VERIFY_DURATION,
    &f::I2P_PEER_LEASE_SETS,
    &f::I2P_LEASE_LOOKUPS_ENDED,
    &f::I2P_LEASE_LOOKUP_DURATION,
    &f::I2P_LEASE_LOOKUP_FLOODFILLS,
    &f::I2P_LEASE_LOOKUP_REFERRALS,
    &f::I2P_LEASE_LOOKUP_DEMOTIONS,
    &f::I2P_LEASE_LOOKUP_LATE_ANSWERS,
    &f::I2P_TUNNEL_TESTS,
    &f::I2P_TUNNELS_REMOVED,
    &f::I2P_TUNNELS_EXPIRED,
    &f::I2P_DRAINING_BYTES,
    &f::I2P_MEMORY_EXHAUSTED,
    &f::I2P_STREAM_OPEN_FAILURES,
    &f::I2P_STREAM_DIALS,
    &f::I2P_STREAM_RESET_CAUSES,
    &f::I2P_STREAMS_CLOSED,
    &f::I2P_STREAM_BYTES,
    &f::I2P_STREAM_ROUND_TRIP,
    &f::I2P_STREAM_LOSSES,
    &f::I2P_STREAM_LOST_PACKETS,
    &f::I2P_STREAM_PATH_MOVES,
    &f::I2P_STREAM_ACK_MOVES,
    &f::I2P_STREAM_SIGNALS,
    &f::I2P_STREAM_HELD_SECONDS,
    &f::I2P_STREAM_PATHS,
    &f::I2P_EVENT_RING_SKIPPED,
];

pub(super) fn role(value: Role) -> &'static str {
    match value {
        Role::Serving => "serving",
        Role::Discovering => "discovering",
    }
}

/// Writes each running generation's record under its role.
pub(super) fn render_events(out: &mut Encoder, routers: &[(Role, Arc<Events>)]) {
    for (held, events) in routers {
        render_one(out, ("router", role(*held)), events);
    }
}

fn render_one(out: &mut Encoder, r: (&'static str, &'static str), events: &Events) {
    for &t in Transport::VALUES {
        for &a in Attempt::VALUES {
            let labels = [r, ("transport", transport(t)), ("attempt", attempt(a))];
            out.sample(&f::I2P_DIALS_STARTED, &labels, events.dials_started(t, a));
            for result in dial_results() {
                out.sample(
                    &f::I2P_DIALS,
                    &[labels[0], labels[1], labels[2], ("result", dial(result))],
                    events.dials(t, a, result),
                );
            }
        }
        for (linked, result) in [(true, "linked"), (false, "failed")] {
            histogram(
                out,
                &f::I2P_DIAL_DURATION,
                &[r, ("transport", transport(t)), ("result", result)],
                events.dial_ms(t, linked),
            );
        }
        for &reason in LinkError::VALUES {
            out.sample(
                &f::I2P_LINKS_ENDED,
                &[
                    r,
                    ("transport", transport(t)),
                    ("reason", link_error(reason)),
                ],
                events.links_ended(t, reason),
            );
        }
    }
    for &kind in LookupKind::VALUES {
        let labels = [r, ("kind", lookup_kind(kind))];
        out.sample(
            &f::I2P_NETDB_LOOKUPS_SENT,
            &labels,
            events.lookups_sent(kind),
        );
        for result in lookup_results() {
            out.sample(
                &f::I2P_NETDB_LOOKUPS,
                &[labels[0], labels[1], ("result", lookup(result))],
                events.lookups(kind, result),
            );
        }
        histogram(
            out,
            &f::I2P_NETDB_LOOKUP_DURATION,
            &labels,
            events.lookup_ms(kind),
        );
    }
    for &source in RecordSource::VALUES {
        for result in admissions() {
            out.sample(
                &f::I2P_NETDB_RECORDS,
                &[
                    r,
                    ("source", record_source(source)),
                    ("result", admission(result)),
                ],
                events.records(source, result),
            );
        }
    }
    for &d in Direction::VALUES {
        for &p in Pool::VALUES {
            let labels = [r, ("direction", direction(d)), ("pool", pool(p))];
            for &n in Near::VALUES {
                for result in build_results() {
                    out.sample(
                        &f::I2P_BUILDS,
                        &[
                            labels[0],
                            labels[1],
                            labels[2],
                            ("near", near(n)),
                            ("result", built(result)),
                        ],
                        events.builds(d, p, n, result),
                    );
                }
            }
            histogram(out, &f::I2P_BUILD_DURATION, &labels, events.build_ms(d, p));
        }
    }
    for &reason in IssueReason::VALUES {
        out.sample(
            &f::I2P_RESEED_SOURCE_FAILURES,
            &[r, ("reason", issue(reason))],
            events.reseed_failures(reason),
        );
    }
    for &outcome in Pass::VALUES {
        out.sample(
            &f::I2P_RESEED_PASSES,
            &[r, ("outcome", pass(outcome))],
            events.reseed_passes(outcome),
        );
    }
    out.sample(&f::I2P_RESEED_IMPORTED, &[r], events.reseed_imported());
    for &by in Side::VALUES {
        out.sample(
            &f::I2P_GARLIC_OPENED,
            &[r, ("by", side(by))],
            events.garlic_opened(by),
        );
        histogram(
            out,
            &f::I2P_GARLIC_ESTABLISH_DURATION,
            &[r, ("by", side(by))],
            events.garlic_establish_ms(by),
        );
    }
    for event in garlic_events() {
        out.sample(
            &f::I2P_GARLIC_EVENTS,
            &[r, ("event", garlic(event))],
            events.garlic_events(event),
        );
    }
    for &t in Trigger::VALUES {
        out.sample(
            &f::I2P_LEASE_SET_PUBLICATIONS,
            &[r, ("trigger", trigger(t))],
            events.leases_published(t),
        );
    }
    histogram(
        out,
        &f::I2P_LEASE_SET_CONFIRM_DURATION,
        &[r],
        events.lease_confirm_ms(),
    );
    histogram(
        out,
        &f::I2P_LEASE_SET_VERIFY_DURATION,
        &[r],
        events.lease_verify_ms(),
    );
    for &source in LeaseSource::VALUES {
        out.sample(
            &f::I2P_PEER_LEASE_SETS,
            &[r, ("source", lease_source(source))],
            events.peer_leases(source),
        );
    }
    for &end in LookupEnd::VALUES {
        out.sample(
            &f::I2P_LEASE_LOOKUPS_ENDED,
            &[r, ("result", lookup_end(end))],
            events.lease_lookups(end),
        );
    }
    for (found, result) in [(true, "found"), (false, "missed")] {
        histogram(
            out,
            &f::I2P_LEASE_LOOKUP_DURATION,
            &[r, ("result", result)],
            events.lease_lookup_ms(found),
        );
    }
    let asked = events.lease_lookup_asked();
    out.histogram(
        &f::I2P_LEASE_LOOKUP_FLOODFILLS,
        &[r],
        &ASKED,
        &asked.buckets,
        asked.sum as f64,
        asked.count(),
    );
    out.sample(
        &f::I2P_LEASE_LOOKUP_REFERRALS,
        &[r],
        events.lease_lookup_referred(),
    );
    out.sample(
        &f::I2P_LEASE_LOOKUP_DEMOTIONS,
        &[r],
        events.lease_lookup_lapsed(),
    );
    out.sample(
        &f::I2P_LEASE_LOOKUP_LATE_ANSWERS,
        &[r],
        events.lease_lookup_late(),
    );
    for result in tunnel_tests() {
        out.sample(
            &f::I2P_TUNNEL_TESTS,
            &[r, ("result", tunnel_test(result))],
            events.tunnel_tests(result),
        );
    }
    for &d in Direction::VALUES {
        for &reason in Removal::VALUES {
            for (draining, spelled) in [(false, "false"), (true, "true")] {
                out.sample(
                    &f::I2P_TUNNELS_REMOVED,
                    &[
                        r,
                        ("direction", direction(d)),
                        ("reason", removal(reason)),
                        ("draining", spelled),
                    ],
                    events.tunnels_removed(d, reason, draining),
                );
            }
        }
        out.sample(
            &f::I2P_TUNNELS_EXPIRED,
            &[r, ("direction", direction(d))],
            events.tunnels_expired(d),
        );
    }
    out.sample(&f::I2P_DRAINING_BYTES, &[r], events.drained_bytes());
    for &c in Class::VALUES {
        out.sample(
            &f::I2P_MEMORY_EXHAUSTED,
            &[r, ("class", class(c))],
            events.budget_exhausted(c),
        );
    }
    render_streams(out, r, events);
    out.sample(&f::I2P_EVENT_RING_SKIPPED, &[r], events.ring_skipped());
}

fn render_streams(out: &mut Encoder, r: (&'static str, &'static str), events: &Events) {
    for &cause in OpenFailure::VALUES {
        out.sample(
            &f::I2P_STREAM_OPEN_FAILURES,
            &[r, ("cause", open_failure(cause))],
            events.stream_open_failures(cause),
        );
    }
    for &end in DialEnd::VALUES {
        out.sample(
            &f::I2P_STREAM_DIALS,
            &[r, ("end", dial_end(end))],
            events.stream_dials(end),
        );
    }
    for &cause in ResetCause::VALUES {
        out.sample(
            &f::I2P_STREAM_RESET_CAUSES,
            &[r, ("cause", reset_cause(cause))],
            events.stream_resets_sent(cause),
        );
    }
    for &end in StreamEnd::VALUES {
        out.sample(
            &f::I2P_STREAMS_CLOSED,
            &[r, ("end", stream_end(end))],
            events.streams_closed(end),
        );
    }
    let bytes = events.stream_bytes();
    out.histogram(
        &f::I2P_STREAM_BYTES,
        &[r],
        &SIZE_BOUNDS,
        &bytes.buckets,
        bytes.sum_bytes as f64,
        bytes.count(),
    );
    histogram(out, &f::I2P_STREAM_ROUND_TRIP, &[r], events.stream_rtt_ms());
    for &rule in LossRule::VALUES {
        let labels = [r, ("rule", loss_rule(rule))];
        out.sample(&f::I2P_STREAM_LOSSES, &labels, events.stream_losses(rule));
        out.sample(
            &f::I2P_STREAM_LOST_PACKETS,
            &labels,
            events.stream_lost_packets(rule),
        );
    }
    for &half in PathHalf::VALUES {
        for &cause in MoveCause::VALUES {
            out.sample(
                &f::I2P_STREAM_PATH_MOVES,
                &[r, ("half", path_half(half)), ("cause", move_cause(cause))],
                events.stream_moves(half, cause),
            );
        }
    }
    for &cause in AckMove::VALUES {
        out.sample(
            &f::I2P_STREAM_ACK_MOVES,
            &[r, ("cause", ack_move(cause))],
            events.stream_ack_moves(cause),
        );
    }
    for &s in Signal::VALUES {
        out.sample(
            &f::I2P_STREAM_SIGNALS,
            &[r, ("signal", signal(s))],
            events.stream_signals(s),
        );
    }
    for &limit in SendLimit::VALUES {
        out.sample_f64(
            &f::I2P_STREAM_HELD_SECONDS,
            &[r, ("limit", send_limit(limit))],
            events.stream_held_ms(limit) as f64 / 1000.0,
        );
    }
    for &change in PathChange::VALUES {
        out.sample(
            &f::I2P_STREAM_PATHS,
            &[r, ("change", path_change(change))],
            events.stream_paths(change),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn distinct<T: Copy>(values: impl IntoIterator<Item = T>, spell: fn(T) -> &'static str) {
        let mut seen = HashSet::new();
        for value in values {
            let label = spell(value);
            assert!(
                label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
                "{label}"
            );
            assert!(seen.insert(label), "{label} is spelled twice");
        }
    }

    #[test]
    fn every_event_label_value_has_one_public_spelling() {
        distinct(Transport::VALUES.iter().copied(), transport);
        distinct(Attempt::VALUES.iter().copied(), attempt);
        distinct(dial_results(), dial);
        distinct(LinkError::VALUES.iter().copied(), link_error);
        distinct(LookupKind::VALUES.iter().copied(), lookup_kind);
        distinct(lookup_results(), lookup);
        distinct(RecordSource::VALUES.iter().copied(), record_source);
        distinct(admissions(), admission);
        distinct(Direction::VALUES.iter().copied(), direction);
        distinct(Pool::VALUES.iter().copied(), pool);
        distinct(Near::VALUES.iter().copied(), near);
        distinct(build_results(), built);
        distinct(Pass::VALUES.iter().copied(), pass);
        distinct(IssueReason::VALUES.iter().copied(), issue);
        distinct(Role::ALL, role);
        distinct(Side::VALUES.iter().copied(), side);
        distinct(garlic_events(), garlic);
        distinct(Trigger::VALUES.iter().copied(), trigger);
        distinct(LeaseSource::VALUES.iter().copied(), lease_source);
        distinct(LookupEnd::VALUES.iter().copied(), lookup_end);
        distinct(tunnel_tests(), tunnel_test);
        distinct(Removal::VALUES.iter().copied(), removal);
        distinct(Class::VALUES.iter().copied(), class);
        distinct(OpenFailure::VALUES.iter().copied(), open_failure);
        distinct(DialEnd::VALUES.iter().copied(), dial_end);
        distinct(ResetCause::VALUES.iter().copied(), reset_cause);
        distinct(StreamEnd::VALUES.iter().copied(), stream_end);
        distinct(LossRule::VALUES.iter().copied(), loss_rule);
        distinct(PathHalf::VALUES.iter().copied(), path_half);
        distinct(MoveCause::VALUES.iter().copied(), move_cause);
        distinct(AckMove::VALUES.iter().copied(), ack_move);
        distinct(Signal::VALUES.iter().copied(), signal);
        distinct(SendLimit::VALUES.iter().copied(), send_limit);
        distinct(PathChange::VALUES.iter().copied(), path_change);
    }

    #[test]
    fn every_event_family_is_in_the_catalog_with_the_labels_it_writes() {
        let mut out = Encoder::new();
        render_events(
            &mut out,
            &Role::ALL.map(|held| (held, Arc::new(Events::new()))),
        );
        let text = out.finish();
        let catalog = super::super::catalog::metric_catalog();
        for family in FAMILIES {
            assert!(catalog.iter().any(|listed| std::ptr::eq(*listed, family)));
            let series = text
                .lines()
                .filter(|line| line.starts_with(family.name) && !line.starts_with('#'))
                .count();
            assert!(series > 0, "{} wrote nothing", family.name);
        }
        // One series per label combination: 2 roles, 2 transports, 2
        // attempts and every dial result.
        let dials = text
            .lines()
            .filter(|line| line.starts_with("weaver_i2p_router_dials_total{"))
            .count();
        assert_eq!(dials, 2 * 2 * 2 * dial_results().count());
    }
}
