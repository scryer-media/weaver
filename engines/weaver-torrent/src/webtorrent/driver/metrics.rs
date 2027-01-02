// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Route-local WebRTC counters, failure classification and snapshot.
use super::*;

use crate::session_stats::webrtc::{SETUP_SECONDS, SetupRole, WebRtcFamily, WebRtcMetric};
use WebRtcMetric::{Event, Resource, Series};

const STATES: [WebRtcMetric; 5] = [
    WebRtcMetric::Checking,
    WebRtcMetric::Securing,
    WebRtcMetric::Opening,
    WebRtcMetric::Open,
    WebRtcMetric::Closing,
];

// Each label with its diagnostic key, the label after `prefix`.
macro_rules! labelled {
    ($prefix:literal: $($label:literal),+ $(,)?) => {
        [$((concat!($prefix, $label), $label)),+]
    };
}
const ENDS: [(&str, &str); 10] = labelled!("ended_":
    "budget",
    "consent",
    "setup_timeout",
    "role",
    "local_identity",
    "link_mtu",
    "dtls",
    "sctp",
    "peer_closed",
    "shutdown",
);
#[derive(Clone, Copy, Debug)]
pub(super) enum Exit {
    PortUnavailable,
    AddressConflict,
    Refused,
    Send,
    AnswerLost,
    Revoked,
}
const EXITS: [(&str, &str); 6] = labelled!("ended_":
    "port_unavailable",
    "address_conflict",
    "refused",
    "send",
    "answer_lost",
    "revoked",
);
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

const TIMEOUTS: [(&str, &str); 4] =
    labelled!("setup_timeout_": "no_candidate", "ice", "dtls", "opening");
// What an ICE-stage timeout had received; together they are the ICE stage.
const ICE_TIMEOUTS: [(&str, &str); 5] = labelled!("setup_timeout_ice_":
    "silent",
    "no_binding",
    "error_only",
    "request_only",
    "valid_pair",
);
const SCTP_PHASES: [&str; 3] = ["before_open", "before_bt_check", "after_bt_check"];
// Each cause with its key in each phase of `SCTP_PHASES`.
macro_rules! sctp_causes {
    ($($cause:literal),+ $(,)?) => {
        [$((
            $cause,
            [
                concat!("sctp_", $cause, "_before_open"),
                concat!("sctp_", $cause, "_before_bt_check"),
                concat!("sctp_", $cause, "_after_bt_check"),
            ],
        )),+]
    };
}
const SCTP_ENDS: [(&str, [&str; 3]); 9] = sctp_causes!(
    "invalid_config",
    "timeout",
    "retransmissions",
    "channel",
    "text",
    "protocol",
    "peer_abort",
    "peer_user_abort",
    "shutdown",
);
// The key of each bucket of `SETUP_SECONDS`, then of the slower setups.
macro_rules! setup_buckets {
    ($($role:literal),+) => {
        [$([
            concat!("setup_", $role, "_le_100ms"),
            concat!("setup_", $role, "_le_250ms"),
            concat!("setup_", $role, "_le_500ms"),
            concat!("setup_", $role, "_le_1s"),
            concat!("setup_", $role, "_le_2500ms"),
            concat!("setup_", $role, "_le_5s"),
            concat!("setup_", $role, "_le_10s"),
            concat!("setup_", $role, "_le_30s"),
            concat!("setup_", $role, "_over_30s"),
        ]),+]
    };
}
const BUCKETS: usize = SETUP_SECONDS.len() + 1;
const SETUP_BUCKETS: [[&str; BUCKETS]; 2] = setup_buckets!("offerer", "answerer");

// Keep counter names and their storage together. Even an idle route emits
// every series at zero, with no per-packet lookups or string allocation.
// Each field is exported in `family` under its own name, with the key
// `prefix` and that name.
macro_rules! route_counters {
    ($ty:ident, $family:path, $prefix:literal { $($name:ident),+ $(,)? }) => {
        #[derive(Default)]
        pub(in crate::webtorrent) struct $ty {
            $(pub(in crate::webtorrent) $name: AtomicU64,)+
        }
        impl $ty {
            fn append(&self, out: &mut Vec<(WebRtcMetric, u64)>) {
                $(out.push((
                    Series(concat!($prefix, stringify!($name)), $family(stringify!($name))),
                    self.$name.load(Relaxed),
                ));)+
            }
        }
    };
}
route_counters!(Events, WebRtcFamily::Event, "" {
    driver_starts,
    driver_start_failures,
    route_losses,
    offers_received,
    answers_unmatched,
    setups_started,
    send_errors,
    stream_write_blocked,
    setup_failures_remembered,
});
route_counters!(Stun, WebRtcFamily::StunEvent, "stun_" {
    resolution_failures,
    probes_sent,
    send_failures,
    bindings,
    invalid_mappings,
    server_changes,
});
route_counters!(Refusals, WebRtcFamily::SetupRefusal, "setup_" {
    torrent_limit,
    process_limit,
    peer_limit,
    peer_failed,
    accept_limit,
});
route_counters!(Drops, WebRtcFamily::PacketDrop, "drop_" {
    regular_queue,
    setup_queue,
    unknown_queue,
    packet_budget,
    read_error,
    dispatch,
    protocol,
    peer_queue,
    address_policy,
    send_backpressure,
});

#[derive(Default)]
pub(in crate::webtorrent) struct Metrics {
    pub(in crate::webtorrent) events: Events,
    pub(in crate::webtorrent) stun: Stun,
    pub(in crate::webtorrent) refusals: Refusals,
    pub(in crate::webtorrent) drops: Drops,
    pub(in crate::webtorrent) received: AtomicU64,
    pub(in crate::webtorrent) received_bytes: AtomicU64,
    pub(in crate::webtorrent) stream_received: AtomicU64,
    pub(in crate::webtorrent) stream_sent: AtomicU64,
    sent: AtomicU64,
    sent_bytes: AtomicU64,
    // By `SetupRole`: channels opened, their setup time and its buckets.
    opened: [AtomicU64; 2],
    setup_nanos: [AtomicU64; 2],
    setup_buckets: [[AtomicU64; BUCKETS]; 2],
    pub(super) states: [AtomicU64; 5],
    ended: [AtomicU64; ENDS.len()],
    exits: [AtomicU64; EXITS.len()],
    timeouts: [AtomicU64; TIMEOUTS.len()],
    ice_timeouts: [AtomicU64; ICE_TIMEOUTS.len()],
    // Setup timeouts after a valid pair and before nomination, in any stage.
    no_nomination: AtomicU64,
    // By cause of `SCTP_ENDS`, then phase of `SCTP_PHASES`.
    sctp: [[AtomicU64; SCTP_PHASES.len()]; SCTP_ENDS.len()],
    /// Peer ids in the failed-setup memories of the route's torrents.
    pub(super) failed_peers: AtomicU64,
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
    }
    pub fn sent(&self, packets: usize, bytes: usize, lost: usize) {
        if lost != 0 {
            self.drops.send_backpressure.fetch_add(lost as u64, Relaxed);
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
        let role = usize::from(!ours);
        self.opened[role].fetch_add(1, Relaxed);
        self.setup_nanos[role].fetch_add(
            u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX),
            Relaxed,
        );
        let seconds = duration.as_secs_f64();
        let bucket = SETUP_SECONDS
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(SETUP_SECONDS.len());
        self.setup_buckets[role][bucket].fetch_add(1, Relaxed);
    }
    /// A setup that timed out with what its ICE had received.
    pub(super) fn setup_timeout(&self, stage: Stage, progress: IceProgress) {
        // DTLS and SCTP can advance on a valid pair before nomination.
        // Count this across phases without changing the phase totals.
        if matches!(progress, IceProgress::Valid) {
            self.no_nomination.fetch_add(1, Relaxed);
        }
        self.end(Reason::SetupTimeout, stage, Some(progress));
    }
    pub(super) fn ended(&self, reason: Reason, stage: Stage) {
        self.end(reason, stage, None);
    }
    fn end(&self, reason: Reason, stage: Stage, progress: Option<IceProgress>) {
        let idx = match reason {
            Reason::Budget => 0,
            Reason::Consent => 1,
            Reason::SetupTimeout => {
                let phase = match stage {
                    Stage::NoCandidate => 0,
                    Stage::Ice | Stage::IceWithInput => {
                        let heard = match (stage, progress) {
                            (Stage::Ice, _) => 0,
                            (_, Some(IceProgress::NoBinding)) => 1,
                            (_, Some(IceProgress::ErrorOnly)) => 2,
                            (_, Some(IceProgress::RequestOnly)) => 3,
                            (_, Some(IceProgress::Valid | IceProgress::Nominated) | None) => 4,
                        };
                        self.ice_timeouts[heard].fetch_add(1, Relaxed);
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
                let cause = match cause {
                    Sctp::InvalidConfig => 0,
                    Sctp::Timeout => 1,
                    Sctp::Retransmissions => 2,
                    Sctp::Channel => 3,
                    Sctp::Text => 4,
                    Sctp::Protocol => 5,
                    Sctp::PeerAbort => 6,
                    Sctp::PeerUserAbort => 7,
                    Sctp::Shutdown => 8,
                };
                let phase = match stage {
                    Stage::Open => 1,
                    Stage::Checked => 2,
                    Stage::NoCandidate
                    | Stage::Ice
                    | Stage::IceWithInput
                    | Stage::Dtls
                    | Stage::Opening => 0,
                };
                self.sctp[cause][phase].fetch_add(1, Relaxed);
                7
            }
            Reason::PeerClosed => 8,
            Reason::Shutdown => 9,
        };
        self.ended[idx].fetch_add(1, Relaxed);
    }
}

fn series<const N: usize>(
    table: [(&'static str, &'static str); N],
    family: fn(&'static str) -> WebRtcFamily,
    counts: &[AtomicU64; N],
) -> impl Iterator<Item = (WebRtcMetric, u64)> {
    table
        .into_iter()
        .map(move |(key, label)| Series(key, family(label)))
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
            (Resource("failed_peers"), m.failed_peers.load(Relaxed)),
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
            (
                WebRtcMetric::OffererNanos,
                m.setup_nanos[SetupRole::Offerer as usize].load(Relaxed),
            ),
            (
                WebRtcMetric::AnswererNanos,
                m.setup_nanos[SetupRole::Answerer as usize].load(Relaxed),
            ),
            (Event("offers_sent"), self.signal.offers_sent.load(Relaxed)),
            (
                Event("answers_sent"),
                self.signal.answers_sent.load(Relaxed),
            ),
            (Event("offers_expired"), expired),
            (Event("offers_answered"), m.answered.load(Relaxed)),
            (Event("resends"), m.resends.load(Relaxed)),
            (Event("peer_address_changes"), m.moves.load(Relaxed)),
            (
                Series(
                    "setup_timeout_ice_no_nomination",
                    WebRtcFamily::Event("setup_timeout_no_nomination"),
                ),
                m.no_nomination.load(Relaxed),
            ),
        ];
        #[cfg(test)]
        out.push((Event("driver_unparks"), m.unparks.load(Relaxed)));
        out.extend(
            STATES
                .into_iter()
                .zip(m.states.each_ref().map(|v| v.load(Relaxed))),
        );
        m.events.append(&mut out);
        m.stun.append(&mut out);
        m.refusals.append(&mut out);
        m.drops.append(&mut out);
        for (names, counts) in [
            [
                ("stun_requests_admitted", "requests_admitted"),
                ("stun_requests_denied", "requests_denied"),
            ],
            [
                ("stun_replies_admitted", "replies_admitted"),
                ("stun_replies_denied", "replies_denied"),
            ],
            [
                ("stun_revocations_admitted", "revocations_admitted"),
                ("stun_revocations_denied", "revocations_denied"),
            ],
        ]
        .into_iter()
        .zip(self.signal.budget.auth_counts())
        {
            out.extend(
                names
                    .into_iter()
                    .map(|(key, label)| Series(key, WebRtcFamily::StunEvent(label)))
                    .zip(counts),
            );
        }
        for role in SetupRole::ALL {
            let i = role as usize;
            out.push((
                Series(
                    ["channels_opened_offerer", "channels_opened_answerer"][i],
                    WebRtcFamily::ChannelsOpened(role),
                ),
                m.opened[i].load(Relaxed),
            ));
            for (bucket, (key, count)) in SETUP_BUCKETS[i]
                .into_iter()
                .zip(&m.setup_buckets[i])
                .enumerate()
            {
                out.push((
                    Series(
                        key,
                        WebRtcFamily::SetupDuration {
                            role,
                            bucket: Some(bucket),
                        },
                    ),
                    count.load(Relaxed),
                ));
            }
        }
        out.extend(series(ENDS, WebRtcFamily::ConnectionEnd, &m.ended));
        out.extend(series(EXITS, WebRtcFamily::ConnectionEnd, &m.exits));
        out.extend(series(TIMEOUTS, WebRtcFamily::SetupTimeout, &m.timeouts));
        out.extend(series(
            ICE_TIMEOUTS,
            WebRtcFamily::IceTimeout,
            &m.ice_timeouts,
        ));
        for ((cause, keys), counts) in SCTP_ENDS.into_iter().zip(&m.sctp) {
            for ((key, phase), count) in keys.into_iter().zip(SCTP_PHASES).zip(counts) {
                out.push((
                    Series(key, WebRtcFamily::SctpEnd { cause, phase }),
                    count.load(Relaxed),
                ));
            }
        }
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
    use crate::session_stats::tracker::TrackerSnapshot;

    fn endpoint() -> Arc<Endpoint> {
        Endpoint::new(
            crate::test_support::socket_factory(),
            None,
            String::new(),
            None,
        )
    }

    fn by_key(endpoint: &Endpoint) -> HashMap<&'static str, u64> {
        let snapshot = endpoint.metrics();
        let values: HashMap<_, _> = snapshot.iter().map(|(k, n)| (k.name(), *n)).collect();
        assert_eq!(values.len(), snapshot.len(), "duplicate diagnostic keys");
        values
    }

    // The sum of a family's series whose labels `pick` takes.
    fn sum(endpoint: &Endpoint, pick: impl Fn(WebRtcFamily) -> bool) -> u64 {
        endpoint
            .metrics()
            .into_iter()
            .filter(|(metric, _)| pick(metric.descriptor().1))
            .map(|(_, n)| n)
            .sum()
    }

    #[test]
    fn setup_times_and_partial_batches_count_only_successes() {
        let endpoint = endpoint();
        let m = &endpoint.metrics;
        let addr = SocketAddr::from(([11, 0, 1, 1], 5000));
        let parts = [(2, addr), (1, addr)];
        for lost in 0..=2 {
            m.sent_batch(&parts, 3, lost);
        }
        m.opened(true, Duration::from_millis(200));
        m.opened(false, Duration::from_millis(350));
        let values = by_key(&endpoint);
        assert_eq!(values["datagrams_sent"], 3);
        assert_eq!(values["udp_bytes_sent"], 5);
        assert_eq!(values["drop_send_backpressure"], 3);
        assert_eq!(
            sum(&endpoint, |f| matches!(f, WebRtcFamily::PacketDrop(_))),
            3
        );
        assert_eq!(values["setup_offerer_nanos"], 200_000_000);
        assert_eq!(values["setup_answerer_nanos"], 350_000_000);
        assert_eq!(values["channels_opened_offerer"], 1);
        assert_eq!(values["channels_opened_answerer"], 1);
        assert_eq!(values["setup_offerer_le_250ms"], 1);
        assert_eq!(values["setup_answerer_le_500ms"], 1);
    }

    #[test]
    fn a_setup_is_counted_in_the_first_bucket_that_holds_it() {
        let endpoint = endpoint();
        let m = &endpoint.metrics;
        for (millis, key) in [
            (0, "setup_offerer_le_100ms"),
            (100, "setup_offerer_le_100ms"),
            (101, "setup_offerer_le_250ms"),
            (1_000, "setup_offerer_le_1s"),
            (2_500, "setup_offerer_le_2500ms"),
            (30_000, "setup_offerer_le_30s"),
            (30_001, "setup_offerer_over_30s"),
        ] {
            let before = by_key(&endpoint)[key];
            m.opened(true, Duration::from_millis(millis));
            assert_eq!(by_key(&endpoint)[key], before + 1, "{millis} ms");
        }
        let buckets = |role| {
            sum(
                &endpoint,
                |f| matches!(f, WebRtcFamily::SetupDuration { role: r, bucket: Some(_) } if r == role),
            )
        };
        assert_eq!(buckets(SetupRole::Offerer), 7);
        assert_eq!(buckets(SetupRole::Answerer), 0);
        assert_eq!(by_key(&endpoint)["channels_opened_offerer"], 7);
    }

    #[test]
    fn connection_failures_report_the_stage_and_sctp_reason() {
        let endpoint = endpoint();
        let metrics = &endpoint.metrics;
        metrics.setup_timeout(Stage::Ice, IceProgress::NoBinding);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::NoBinding);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::ErrorOnly);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::RequestOnly);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::Valid);
        metrics.setup_timeout(Stage::Dtls, IceProgress::Valid);
        metrics.setup_timeout(Stage::Opening, IceProgress::Valid);
        metrics.setup_timeout(Stage::Opening, IceProgress::Nominated);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Opening);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Checked);
        metrics.ended(Reason::Sctp(Sctp::Channel), Stage::Opening);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Open);
        metrics.ended(Reason::Sctp(Sctp::PeerUserAbort), Stage::Open);
        let report = by_key(&endpoint);
        for (name, count) in [
            ("ended_setup_timeout", 8),
            ("ended_sctp", 5),
            ("setup_timeout_ice", 5),
            ("setup_timeout_ice_silent", 1),
            ("setup_timeout_ice_no_binding", 1),
            ("setup_timeout_ice_error_only", 1),
            ("setup_timeout_ice_request_only", 1),
            ("setup_timeout_ice_valid_pair", 1),
            ("setup_timeout_ice_no_nomination", 3),
            ("setup_timeout_dtls", 1),
            ("setup_timeout_opening", 2),
            ("sctp_channel_before_open", 1),
            ("sctp_peer_abort_before_open", 1),
            ("sctp_peer_abort_before_bt_check", 1),
            ("sctp_peer_abort_after_bt_check", 1),
            ("sctp_peer_user_abort_before_bt_check", 1),
            ("sctp_peer_user_abort_before_open", 0),
            ("sctp_protocol_before_open", 0),
        ] {
            assert_eq!(report.get(name), Some(&count), "{name}");
        }
    }

    // Each series of a family has its own labels, so a sum over the family
    // counts every value once. The WebSocket tracker family is the one the
    // session adds.
    #[test]
    fn no_label_value_repeats_within_a_family() {
        let mut seen = std::collections::HashSet::new();
        let tracker = TrackerSnapshot::default();
        for (metric, _) in endpoint()
            .metrics()
            .into_iter()
            .chain(tracker.websocket_metrics())
        {
            let family = metric.descriptor().1;
            assert!(seen.insert(family), "{family:?} repeats");
        }
    }

    // Every end of every stage, so each family is checked against the one
    // it divides.
    #[test]
    fn the_end_families_sum_to_the_ends_they_divide() {
        let endpoint = endpoint();
        let metrics = &endpoint.metrics;
        let stages = [
            Stage::NoCandidate,
            Stage::Ice,
            Stage::IceWithInput,
            Stage::Dtls,
            Stage::Opening,
            Stage::Open,
            Stage::Checked,
        ];
        let progress = [
            IceProgress::NoBinding,
            IceProgress::ErrorOnly,
            IceProgress::RequestOnly,
            IceProgress::Valid,
            IceProgress::Nominated,
        ];
        let causes = [
            Sctp::InvalidConfig,
            Sctp::Timeout,
            Sctp::Retransmissions,
            Sctp::Channel,
            Sctp::Text,
            Sctp::Protocol,
            Sctp::PeerAbort,
            Sctp::PeerUserAbort,
            Sctp::Shutdown,
        ];
        for stage in stages {
            metrics.ended(Reason::SetupTimeout, stage);
            for progress in progress {
                metrics.setup_timeout(stage, progress);
            }
            for cause in causes {
                metrics.ended(Reason::Sctp(cause), stage);
            }
            metrics.ended(Reason::PeerClosed, stage);
        }
        use WebRtcFamily::{ConnectionEnd, IceTimeout, SctpEnd, SetupTimeout};
        let ends = |reason| sum(&endpoint, |f| f == ConnectionEnd(reason));
        assert_eq!(ends("sctp"), (stages.len() * causes.len()) as u64);
        assert_eq!(
            sum(&endpoint, |f| matches!(f, SctpEnd { .. })),
            ends("sctp")
        );
        assert_eq!(
            sum(&endpoint, |f| matches!(f, IceTimeout(_))),
            sum(&endpoint, |f| f == SetupTimeout("ice"))
        );
        assert_eq!(
            sum(&endpoint, |f| matches!(f, SetupTimeout(_))),
            ends("setup_timeout")
        );
        assert_eq!(ends("setup_timeout"), (stages.len() * 6) as u64);
    }
}
