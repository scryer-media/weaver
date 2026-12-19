// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Route-local WebRTC counters, failure classification and snapshot.
use super::*;

use crate::session_stats::webrtc::WebRtcMetric;
use WebRtcMetric::{Event, Resource};

const STATES: [WebRtcMetric; 5] = [
    WebRtcMetric::Checking,
    WebRtcMetric::Securing,
    WebRtcMetric::Opening,
    WebRtcMetric::Open,
    WebRtcMetric::Closing,
];
const ENDS: [&str; 10] = [
    "ended_budget",
    "ended_consent",
    "ended_setup_timeout",
    "ended_role",
    "ended_local_identity",
    "ended_link_mtu",
    "ended_dtls",
    "ended_sctp",
    "ended_peer_closed",
    "ended_shutdown",
];
#[derive(Clone, Copy, Debug)]
pub(super) enum Exit {
    PortUnavailable,
    AddressConflict,
    Refused,
    Send,
    AnswerLost,
    Revoked,
}
const EXITS: [&str; 6] = [
    "ended_port_unavailable",
    "ended_address_conflict",
    "ended_refused",
    "ended_send",
    "ended_answer_lost",
    "ended_revoked",
];
// Keep the last setup stage through Closing, including an abort before
// the data channel opened. A successful admission is never a setup loss.
#[derive(Clone, Copy, Debug)]
pub(super) enum Stage {
    NoCandidate,
    Ice,
    IceWithInput,
    Dtls,
    Opening,
    Open,
    Checked,
}

const TIMEOUTS: [&str; 4] = [
    "setup_timeout_no_candidate",
    "setup_timeout_ice",
    "setup_timeout_dtls",
    "setup_timeout_opening",
];
const ICE_TIMEOUTS: [&str; 4] = [
    "setup_timeout_ice_no_binding",
    "setup_timeout_ice_error_only",
    "setup_timeout_ice_request_only",
    "setup_timeout_ice_no_nomination",
];
const SCTP_ENDS: [&str; 8] = [
    "sctp_invalid_config",
    "sctp_timeout",
    "sctp_retransmissions",
    "sctp_channel",
    "sctp_text",
    "sctp_protocol",
    "sctp_peer_abort",
    "sctp_shutdown",
];

// Keep event names and their storage together. Even an idle route emits
// every series at zero, with no per-packet lookups or string allocation.
macro_rules! route_events {
    ($($name:ident),+ $(,)?) => {
        #[derive(Default)]
        pub(in crate::webtorrent) struct Events {
            $(pub(in crate::webtorrent) $name: AtomicU64,)+
        }
        impl Events {
            fn append(&self, out: &mut Vec<(WebRtcMetric, u64)>) {
                $(out.push((Event(stringify!($name)), self.$name.load(Relaxed)));)+
            }
        }
    };
}
route_events!(
    driver_starts,
    driver_start_failures,
    route_losses,
    stun_resolution_failures,
    stun_probes_sent,
    stun_send_failures,
    stun_bindings,
    stun_invalid_mappings,
    offers_received,
    answers_unmatched,
    setups_started,
    setup_torrent_limit,
    setup_process_limit,
    setup_peer_limit,
    setup_peer_failed,
    setup_accept_limit,
    channels_opened,
    channels_opened_offerer,
    channels_opened_answerer,
    drop_regular_queue,
    drop_setup_queue,
    drop_unknown_queue,
    drop_packet_budget,
    drop_read_error,
    drop_dispatch,
    drop_protocol,
    drop_peer_queue,
    drop_address_policy,
    drop_send_backpressure,
    send_errors,
    stream_write_blocked,
);

#[derive(Default)]
pub(in crate::webtorrent) struct Metrics {
    pub(in crate::webtorrent) events: Events,
    pub(in crate::webtorrent) received: AtomicU64,
    pub(in crate::webtorrent) received_bytes: AtomicU64,
    pub(in crate::webtorrent) stream_received: AtomicU64,
    pub(in crate::webtorrent) stream_sent: AtomicU64,
    sent: AtomicU64,
    sent_bytes: AtomicU64,
    offerer_nanos: AtomicU64,
    answerer_nanos: AtomicU64,
    pub(super) states: [AtomicU64; 5],
    ended: [AtomicU64; ENDS.len()],
    exits: [AtomicU64; EXITS.len()],
    timeouts: [AtomicU64; TIMEOUTS.len()],
    sctp: [AtomicU64; SCTP_ENDS.len()],
    user_abort: AtomicU64,
    abort_stage: [AtomicU64; 3],
    ice_input: [AtomicU64; 2],
    ice_progress: [AtomicU64; ICE_TIMEOUTS.len()],
    before_open: AtomicU64,
    after_open: AtomicU64,
    pub(super) dropped: AtomicU64,
    pub(super) resends: AtomicU64,
    pub(super) moves: AtomicU64,
    pub(super) answered: AtomicU64,
    #[cfg(test)]
    pub(super) unparks: AtomicU64,
}
impl Metrics {
    pub(super) fn exit(&self, reason: Exit) {
        self.exits[reason as usize].fetch_add(1, Relaxed);
    }
    pub fn drop_packet(&self, cause: &AtomicU64) {
        cause.fetch_add(1, Relaxed);
        self.dropped.fetch_add(1, Relaxed);
    }
    pub fn sent(&self, packets: usize, bytes: usize, lost: usize) {
        if lost != 0 {
            self.events
                .drop_send_backpressure
                .fetch_add(lost as u64, Relaxed);
            self.dropped.fetch_add(lost as u64, Relaxed);
        }
        if packets != 0 {
            self.sent.fetch_add(packets as u64, Relaxed);
            self.sent_bytes.fetch_add(bytes as u64, Relaxed);
        }
    }
    pub fn sent_batch(&self, parts: &[(usize, SocketAddr)], bytes: usize, lost: usize) {
        let sent = parts.len() - lost;
        let written = if lost == 0 {
            bytes
        } else {
            parts[..sent].iter().map(|(n, _)| *n).sum()
        };
        self.sent(sent, written, lost);
    }
    pub(super) fn opened(&self, ours: bool, duration: Duration) {
        let (opens, nanos) = if ours {
            (&self.events.channels_opened_offerer, &self.offerer_nanos)
        } else {
            (&self.events.channels_opened_answerer, &self.answerer_nanos)
        };
        opens.fetch_add(1, Relaxed);
        nanos.fetch_add(
            u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX),
            Relaxed,
        );
        self.events.channels_opened.fetch_add(1, Relaxed);
    }
    pub(super) fn setup_timeout(&self, stage: Stage, progress: IceProgress) {
        self.ended(Reason::SetupTimeout, stage);
        let idx = match (stage, progress) {
            (Stage::IceWithInput, IceProgress::NoBinding) => 0,
            (Stage::IceWithInput, IceProgress::ErrorOnly) => 1,
            (Stage::IceWithInput, IceProgress::RequestOnly) => 2,
            // DTLS and SCTP can advance on a valid pair before nomination.
            // Count this across phases without changing the phase totals.
            (_, IceProgress::Valid) => 3,
            _ => return,
        };
        self.ice_progress[idx].fetch_add(1, Relaxed);
    }
    pub(super) fn ended(&self, reason: Reason, stage: Stage) {
        let idx = match reason {
            Reason::Budget => 0,
            Reason::Consent => 1,
            Reason::SetupTimeout => {
                let phase = match stage {
                    Stage::NoCandidate => 0,
                    Stage::Ice | Stage::IceWithInput => {
                        let input = usize::from(matches!(stage, Stage::IceWithInput));
                        self.ice_input[input].fetch_add(1, Relaxed);
                        1
                    }
                    Stage::Dtls => 2,
                    Stage::Opening | Stage::Open | Stage::Checked => 3,
                };
                self.timeouts[phase].fetch_add(1, Relaxed);
                2
            }
            Reason::Role => 3,
            Reason::LocalIdentity => 4,
            Reason::LinkMtu => 5,
            Reason::Dtls(_) => 6,
            Reason::Sctp(cause) => {
                let kind = match cause {
                    Sctp::InvalidConfig => 0,
                    Sctp::Timeout => 1,
                    Sctp::Retransmissions => 2,
                    Sctp::Channel => 3,
                    Sctp::Text => 4,
                    Sctp::Protocol => 5,
                    Sctp::PeerAbort => 6,
                    Sctp::PeerUserAbort => {
                        self.user_abort.fetch_add(1, Relaxed);
                        6
                    }
                    Sctp::Shutdown => 7,
                };
                self.sctp[kind].fetch_add(1, Relaxed);
                if matches!(cause, Sctp::PeerAbort | Sctp::PeerUserAbort) {
                    let phase = match stage {
                        Stage::Open => 1,
                        Stage::Checked => 2,
                        _ => 0,
                    };
                    self.abort_stage[phase].fetch_add(1, Relaxed);
                }
                if matches!(stage, Stage::Open | Stage::Checked) {
                    self.after_open.fetch_add(1, Relaxed);
                } else {
                    self.before_open.fetch_add(1, Relaxed);
                }
                7
            }
            Reason::PeerClosed => 8,
            Reason::Shutdown => 9,
        };
        self.ended[idx].fetch_add(1, Relaxed);
    }
}

fn events<const N: usize>(
    names: [&'static str; N],
    counts: &[AtomicU64; N],
) -> impl Iterator<Item = (WebRtcMetric, u64)> {
    names
        .into_iter()
        .map(Event)
        .zip(counts.each_ref().map(|n| n.load(Relaxed)))
}

impl Endpoint {
    pub(super) fn snapshot(&self) -> Vec<(WebRtcMetric, u64)> {
        let m = &self.metrics;
        let (expired, pending) = self.signal.offer_counts();
        let mut out = vec![
            (Resource("offers_pending"), pending),
            (
                Resource("tracker_socket_tasks"),
                self.signal.hub.actor_count(),
            ),
            (
                Resource("accept_queue"),
                (self.accept.max_capacity() - self.accept.capacity()) as u64,
            ),
            (WebRtcMetric::DatagramsReceived, m.received.load(Relaxed)),
            (WebRtcMetric::DatagramsSent, m.sent.load(Relaxed)),
            (
                WebRtcMetric::UdpBytesReceived,
                m.received_bytes.load(Relaxed),
            ),
            (WebRtcMetric::UdpBytesSent, m.sent_bytes.load(Relaxed)),
            (
                WebRtcMetric::StreamBytesReceived,
                m.stream_received.load(Relaxed),
            ),
            (WebRtcMetric::StreamBytesSent, m.stream_sent.load(Relaxed)),
            (WebRtcMetric::OffererNanos, m.offerer_nanos.load(Relaxed)),
            (WebRtcMetric::AnswererNanos, m.answerer_nanos.load(Relaxed)),
            (Event("offers_sent"), self.signal.offers_sent.load(Relaxed)),
            (
                Event("answers_sent"),
                self.signal.answers_sent.load(Relaxed),
            ),
            (Event("offers_expired"), expired),
            (Event("offers_answered"), m.answered.load(Relaxed)),
            (Event("packets_dropped"), m.dropped.load(Relaxed)),
            (Event("resends"), m.resends.load(Relaxed)),
            (Event("peer_address_changes"), m.moves.load(Relaxed)),
        ];
        #[cfg(test)]
        out.push((Event("driver_unparks"), m.unparks.load(Relaxed)));
        out.extend(
            STATES
                .into_iter()
                .zip(m.states.each_ref().map(|v| v.load(Relaxed))),
        );
        m.events.append(&mut out);
        for (names, counts) in [
            ["stun_requests_admitted", "stun_requests_denied"],
            ["stun_replies_admitted", "stun_replies_denied"],
            ["stun_revocations_admitted", "stun_revocations_denied"],
        ]
        .into_iter()
        .zip(self.signal.budget.auth_counts())
        {
            out.extend(names.into_iter().map(Event).zip(counts));
        }
        out.extend(events(ENDS, &m.ended));
        out.extend(events(EXITS, &m.exits));
        out.extend(events(TIMEOUTS, &m.timeouts));
        out.extend(events(ICE_TIMEOUTS, &m.ice_progress));
        out.extend(events(SCTP_ENDS, &m.sctp));
        // Cause 12 is a subset of peer aborts. Keep both original totals.
        out.push((Event("sctp_peer_user_abort"), m.user_abort.load(Relaxed)));
        out.push((Event("sctp_before_open"), m.before_open.load(Relaxed)));
        out.push((Event("sctp_after_open"), m.after_open.load(Relaxed)));
        out.extend([
            (
                Event("setup_timeout_ice_silent"),
                m.ice_input[0].load(Relaxed),
            ),
            (
                Event("setup_timeout_ice_with_input"),
                m.ice_input[1].load(Relaxed),
            ),
            (
                Event("sctp_peer_abort_before_open"),
                m.abort_stage[0].load(Relaxed),
            ),
            (
                Event("sctp_peer_abort_before_bt_check"),
                m.abort_stage[1].load(Relaxed),
            ),
            (
                Event("sctp_peer_abort_after_bt_check"),
                m.abort_stage[2].load(Relaxed),
            ),
        ]);
        let active = self.active.lock();
        out.push((Resource("active_hashes"), active.torrents.len() as u64));
        out.push((Resource("draining_hashes"), active.closing.len() as u64));
        let run = active.run.clone();
        drop(active);
        let mut sockets = 0;
        let mut queues = [0; 3];
        let mut counts = [0; 4];
        if let Some(run) = run.filter(|r| !r.stop.is_cancelled()) {
            let mut observe = |port: &Port| {
                sockets += 1;
                for (n, value) in counts.iter_mut().zip(port.sources.source_counts()) {
                    *n += value;
                }
                for (n, value) in queues.iter_mut().zip(port.queue_depths()) {
                    *n += value;
                }
            };
            observe(run.primary());
            for port in run.extras.lock().iter().filter_map(Weak::upgrade) {
                observe(&port);
            }
        }
        out.extend(
            ["regular_queue", "setup_queue", "unknown_queue"]
                .map(Resource)
                .into_iter()
                .zip(queues),
        );
        out.push((Resource("udp_sockets"), sockets));
        out.extend(
            [
                WebRtcMetric::Route,
                WebRtcMetric::Mapping,
                WebRtcMetric::Dht,
                WebRtcMetric::Stun,
            ]
            .into_iter()
            .zip(counts),
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn setup_times_and_partial_batches_count_only_successes() {
        let endpoint = Endpoint::new(
            crate::test_support::socket_factory(),
            None,
            String::new(),
            None,
        );
        let m = &endpoint.metrics;
        let addr = SocketAddr::from(([11, 0, 1, 1], 5000));
        let parts = [(2, addr), (1, addr)];
        for lost in 0..=2 {
            m.sent_batch(&parts, 3, lost);
        }
        m.opened(true, Duration::from_millis(200));
        m.opened(false, Duration::from_millis(350));
        let snapshot = endpoint.metrics();
        let values: HashMap<_, _> = snapshot.iter().map(|(k, n)| (k.name(), *n)).collect();
        assert_eq!(values.len(), snapshot.len(), "duplicate diagnostic keys");
        assert_eq!(values["datagrams_sent"], 3);
        assert_eq!(values["udp_bytes_sent"], 5);
        assert_eq!(values["packets_dropped"], 3);
        assert_eq!(values["drop_send_backpressure"], 3);
        assert_eq!(values["setup_offerer_nanos"], 200_000_000);
        assert_eq!(values["setup_answerer_nanos"], 350_000_000);
    }

    #[test]
    fn connection_failures_report_the_stage_and_sctp_reason() {
        let endpoint = Endpoint::new(
            crate::test_support::socket_factory(),
            None,
            String::new(),
            None,
        );
        let metrics = &endpoint.metrics;
        metrics.setup_timeout(Stage::Ice, IceProgress::NoBinding);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::NoBinding);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::ErrorOnly);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::RequestOnly);
        metrics.setup_timeout(Stage::Dtls, IceProgress::Valid);
        metrics.setup_timeout(Stage::Opening, IceProgress::Valid);
        metrics.setup_timeout(Stage::Opening, IceProgress::Nominated);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Opening);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Checked);
        metrics.ended(Reason::Sctp(Sctp::Channel), Stage::Opening);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Open);
        metrics.ended(Reason::Sctp(Sctp::PeerUserAbort), Stage::Open);
        let report: HashMap<_, _> = endpoint
            .metrics()
            .into_iter()
            .map(|(metric, count)| (metric.name(), count))
            .collect();
        for (name, count) in [
            ("ended_setup_timeout", 7),
            ("ended_sctp", 5),
            ("setup_timeout_ice", 4),
            ("setup_timeout_ice_silent", 1),
            ("setup_timeout_ice_with_input", 3),
            ("setup_timeout_ice_no_binding", 1),
            ("setup_timeout_ice_error_only", 1),
            ("setup_timeout_ice_request_only", 1),
            ("setup_timeout_ice_no_nomination", 2),
            ("setup_timeout_dtls", 1),
            ("setup_timeout_opening", 2),
            ("sctp_before_open", 2),
            ("sctp_after_open", 3),
            ("sctp_channel", 1),
            ("sctp_peer_abort", 4),
            ("sctp_peer_abort_before_open", 1),
            ("sctp_peer_abort_before_bt_check", 2),
            ("sctp_peer_abort_after_bt_check", 1),
            ("sctp_peer_user_abort", 1),
            ("sctp_protocol", 0),
        ] {
            assert_eq!(report.get(name), Some(&count), "{name}");
        }
    }
}
