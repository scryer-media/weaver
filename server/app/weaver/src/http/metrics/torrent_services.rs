// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What each open torrent session asked of the services it finds peers
// through, what became of the connections peers opened to it, and what
// held it back.
//
// Every figure is a count the session keeps and the torrent service read
// when it last published: rendering reads the published copy, and does the
// same work however many torrents and trackers a session has. No label
// names a tracker, a peer or a torrent.

use weaver_server_core::torrents::metrics::dht::{DhtIgnored, DhtQuery, DhtQueryEnd};
use weaver_server_core::torrents::metrics::i2p_dht::{
    I2pDhtBindFailed, I2pDhtDropped, I2pDhtSnapshot,
};
use weaver_server_core::torrents::metrics::incoming::{
    Already, EncryptionEnd, FromAddress, Held, IncomingEnd, PortOrder,
};
use weaver_server_core::torrents::metrics::network::{HolepunchEvent, PortMapResult, PortMapper};
use weaver_server_core::torrents::metrics::swarm::Transport;
use weaver_server_core::torrents::metrics::tracker::{AnnounceEvent, TrackerKind, TrackerResult};
use weaver_server_core::torrents::metrics::web_seed::WebSeedResult;
use weaver_server_core::torrents::metrics::{
    CheckSeries, SETUP_SECONDS, SessionSeries, SetupRole, WebRtcFamily,
};

use super::catalog as f;
use super::encode::Encoder;

fn seconds(nanos: u64) -> f64 {
    nanos as f64 / 1e9
}

pub(super) fn render(out: &mut Encoder, routes: &[SessionSeries]) {
    let open = || routes.iter().filter(|session| session.open);
    for session in open() {
        for kind in TrackerKind::ALL {
            for event in AnnounceEvent::ALL {
                for result in TrackerResult::ALL {
                    out.sample(
                        &f::TORRENT_TRACKER_ANNOUNCES,
                        &[
                            ("route", session.route.as_str()),
                            ("kind", kind.as_str()),
                            ("event", event.as_str()),
                            ("result", result.as_str()),
                        ],
                        session.trackers.announces[*kind as usize][*event as usize]
                            [*result as usize],
                    );
                }
            }
        }
    }
    for session in open() {
        for kind in TrackerKind::ALL {
            out.sample_f64(
                &f::TORRENT_TRACKER_ANNOUNCE_SECONDS,
                &[("route", session.route.as_str()), ("kind", kind.as_str())],
                seconds(session.trackers.announce_nanos[*kind as usize]),
            );
        }
    }
    for session in open() {
        for kind in TrackerKind::ALL {
            out.sample(
                &f::TORRENT_TRACKER_PEERS,
                &[("route", session.route.as_str()), ("kind", kind.as_str())],
                session.trackers.peers[*kind as usize],
            );
        }
    }
    for session in open() {
        let route = ("route", session.route.as_str());
        // By role: the setup duration buckets, then their sum in nanoseconds.
        let mut setups = [([0; SETUP_SECONDS.len() + 1], 0); 2];
        let mut timed = false;
        for &(metric, count) in &session.webrtc {
            let (family, label) = match metric.descriptor().1 {
                WebRtcFamily::Connection(state) => {
                    (&f::TORRENT_WEBRTC_CONNECTIONS, ("state", state))
                }
                WebRtcFamily::Candidate(source) => {
                    (&f::TORRENT_WEBRTC_CANDIDATES, ("source", source))
                }
                WebRtcFamily::Resource(name) => (&f::TORRENT_WEBRTC_RESOURCES, ("resource", name)),
                WebRtcFamily::Datagrams(d) => (&f::TORRENT_WEBRTC_DATAGRAMS, ("direction", d)),
                WebRtcFamily::UdpBytes(d) => (&f::TORRENT_WEBRTC_UDP_BYTES, ("direction", d)),
                WebRtcFamily::StreamBytes(d) => (&f::TORRENT_WEBRTC_STREAM_BYTES, ("direction", d)),
                WebRtcFamily::Event(event) => (&f::TORRENT_WEBRTC_EVENTS, ("event", event)),
                WebRtcFamily::ConnectionEnd(reason) => {
                    (&f::TORRENT_WEBRTC_CONNECTION_ENDS, ("reason", reason))
                }
                WebRtcFamily::SetupTimeout(stage) => {
                    (&f::TORRENT_WEBRTC_SETUP_TIMEOUTS, ("stage", stage))
                }
                WebRtcFamily::IceTimeout(progress) => {
                    (&f::TORRENT_WEBRTC_ICE_TIMEOUTS, ("progress", progress))
                }
                WebRtcFamily::SctpEnd { cause, phase } => {
                    out.sample(
                        &f::TORRENT_WEBRTC_SCTP_ENDS,
                        &[route, ("cause", cause), ("phase", phase)],
                        count,
                    );
                    continue;
                }
                WebRtcFamily::PacketDrop(cause) => {
                    (&f::TORRENT_WEBRTC_PACKET_DROPS, ("cause", cause))
                }
                WebRtcFamily::SetupRefusal(reason) => {
                    (&f::TORRENT_WEBRTC_SETUP_REFUSALS, ("reason", reason))
                }
                WebRtcFamily::ChannelsOpened(role) => {
                    (&f::TORRENT_WEBRTC_CHANNELS_OPENED, ("role", role.as_str()))
                }
                WebRtcFamily::StunEvent(event) => {
                    (&f::TORRENT_WEBRTC_STUN_EVENTS, ("event", event))
                }
                WebRtcFamily::SetupDuration { role, bucket } => {
                    timed = true;
                    let (buckets, nanos) = &mut setups[role as usize];
                    match bucket {
                        Some(bucket) => buckets[bucket] = count,
                        None => *nanos = count,
                    }
                    continue;
                }
                WebRtcFamily::TrackerSocket(event) => {
                    (&f::TORRENT_TRACKER_WEBSOCKET_EVENTS, ("event", event))
                }
            };
            out.sample(family, &[route, label], count);
        }
        if timed {
            for role in SetupRole::ALL {
                let (buckets, nanos) = &setups[role as usize];
                out.histogram(
                    &f::TORRENT_WEBRTC_SETUP_DURATION,
                    &[route, ("role", role.as_str())],
                    &SETUP_SECONDS,
                    buckets,
                    seconds(*nanos),
                    buckets.iter().sum(),
                );
            }
        }
    }
    // Every WebRTC route uses the same fitted process budget.
    if let Some(session) = open().find(|s| !s.webrtc_pools.is_empty()) {
        for pool in &session.webrtc_pools {
            let labels = [("pool", pool.name)];
            let (used, limit) = if pool.in_slots {
                (
                    &f::TORRENT_WEBRTC_BUDGET_SLOTS,
                    &f::TORRENT_WEBRTC_BUDGET_LIMIT_SLOTS,
                )
            } else {
                (
                    &f::TORRENT_WEBRTC_BUDGET_BYTES,
                    &f::TORRENT_WEBRTC_BUDGET_LIMIT_BYTES,
                )
            };
            out.sample(used, &labels, pool.used);
            out.sample(limit, &labels, pool.limit);
            out.sample(&f::TORRENT_WEBRTC_BUDGET_DENIALS, &labels, pool.denials);
        }
    }
    dht(out, routes);
    i2p_dht(out, routes);
    incoming(out, routes);
    web_seeds(out, routes);
    peer_sends(out, routes);
    network(out, routes);
}

/// The piece checks of the whole process, once and under no route.
pub(super) fn render_checks(out: &mut Encoder, check: &CheckSeries) {
    out.sample(&f::TORRENT_CHECK_READ_CALLS, &[], check.read_calls);
    out.sample(&f::TORRENT_CHECK_READ_BYTES, &[], check.read_bytes);
    out.sample_f64(
        &f::TORRENT_CHECK_READ_SECONDS,
        &[],
        seconds(check.read_nanos),
    );
    out.sample(&f::TORRENT_CHECK_READ_SEEKS, &[], check.read_seeks);
    out.sample(&f::TORRENT_CHECK_PIECES_HASHED, &[], check.pieces_hashed);
    out.sample_f64(
        &f::TORRENT_CHECK_HASH_SECONDS,
        &[],
        seconds(check.hash_nanos),
    );
    out.sample(
        &f::TORRENT_SEED_CHECKS_STARTED,
        &[],
        check.seed_checks_started,
    );
    out.sample(
        &f::TORRENT_SEED_CHECKS_JOINED,
        &[],
        check.seed_checks_joined,
    );
}

fn network(out: &mut Encoder, routes: &[SessionSeries]) {
    let open = || routes.iter().filter(|session| session.open);
    for session in open() {
        for mapper in PortMapper::ALL {
            for result in PortMapResult::ALL {
                out.sample(
                    &f::TORRENT_PORT_MAPPING_REPORTS,
                    &[
                        ("route", session.route.as_str()),
                        ("mapper", mapper.as_str()),
                        ("result", result.as_str()),
                    ],
                    session.network.port_maps[*mapper as usize][*result as usize],
                );
            }
        }
    }
    for session in open() {
        for event in HolepunchEvent::ALL {
            out.sample(
                &f::TORRENT_HOLEPUNCH_EVENTS,
                &[("route", session.route.as_str()), ("event", event.as_str())],
                session.network.holepunch[*event as usize],
            );
        }
    }
    let lsd = || open().filter_map(|session| Some((session.route.as_str(), session.lsd?)));
    for (route, lsd) in lsd() {
        out.sample(&f::TORRENT_LSD_SENT, &[("route", route)], lsd.sent);
    }
    for (route, lsd) in lsd() {
        out.sample(&f::TORRENT_LSD_RECEIVED, &[("route", route)], lsd.received);
    }
    for (route, lsd) in lsd() {
        out.sample(
            &f::TORRENT_LSD_PEERS_FOUND,
            &[("route", route)],
            lsd.peers_found,
        );
    }
    const DIRECTIONS: [&str; 2] = ["down", "up"];
    for session in open() {
        for (direction, waits) in DIRECTIONS.into_iter().zip(session.limiter.waits) {
            out.sample(
                &f::TORRENT_RATE_LIMIT_WAITS,
                &[("route", session.route.as_str()), ("direction", direction)],
                waits,
            );
        }
    }
    for session in open() {
        for (direction, nanos) in DIRECTIONS.into_iter().zip(session.limiter.wait_nanos) {
            out.sample_f64(
                &f::TORRENT_RATE_LIMIT_WAIT_SECONDS,
                &[("route", session.route.as_str()), ("direction", direction)],
                seconds(nanos),
            );
        }
    }
}

fn web_seeds(out: &mut Encoder, routes: &[SessionSeries]) {
    let open = || routes.iter().filter(|session| session.open);
    for session in open() {
        for result in WebSeedResult::ALL {
            out.sample(
                &f::TORRENT_WEB_SEED_REQUESTS,
                &[
                    ("route", session.route.as_str()),
                    ("result", result.as_str()),
                ],
                session.web_seeds.requests[*result as usize],
            );
        }
    }
    let per_route = |out: &mut Encoder, family, value: fn(&SessionSeries) -> u64| {
        for session in open() {
            out.sample(family, &[("route", session.route.as_str())], value(session));
        }
    };
    per_route(out, &f::TORRENT_WEB_SEED_BYTES, |s| s.web_seeds.bytes);
    per_route(out, &f::TORRENT_WEB_SEED_WAITS, |s| s.web_seeds.waits);
    per_route(out, &f::TORRENT_WEB_SEED_FAILED, |s| s.web_seeds.failed);
}

fn peer_sends(out: &mut Encoder, routes: &[SessionSeries]) {
    let open = || {
        routes
            .iter()
            .filter(|session| session.open)
            .map(|session| (session.route.as_str(), &session.peer_sends))
    };
    for (route, sends) in open() {
        for (result, sockets) in [
            ("granted", sends.granted),
            ("capped", sends.capped),
            ("failed", sends.failed),
        ] {
            out.sample(
                &f::TORRENT_SEND_BUFFER_SOCKETS,
                &[("route", route), ("result", result)],
                sockets,
            );
        }
    }
    for (route, sends) in open() {
        if let Some(asked) = sends.asked {
            out.sample(
                &f::TORRENT_SEND_BUFFER_ASKED,
                &[("route", route)],
                asked.get(),
            );
        }
    }
    for (route, sends) in open() {
        for (bound, bytes) in [("smallest", sends.smallest), ("largest", sends.largest)] {
            if let Some(bytes) = bytes {
                out.sample(
                    &f::TORRENT_SEND_BUFFER_GRANTED,
                    &[("route", route), ("bound", bound)],
                    bytes,
                );
            }
        }
    }
    for (route, sends) in open() {
        let Some(time) = sends.time else { continue };
        for (state, spent) in [
            ("busy", time.busy),
            ("send_buffer", time.send_buffer),
            ("receive_window", time.receive_window),
        ] {
            out.sample_f64(
                &f::TORRENT_SEND_SECONDS,
                &[("route", route), ("state", state)],
                spent.as_secs_f64(),
            );
        }
    }
}

fn incoming(out: &mut Encoder, routes: &[SessionSeries]) {
    let open = || routes.iter().filter(|session| session.open);
    for session in open() {
        for transport in Transport::ALL {
            for end in IncomingEnd::ALL {
                out.sample(
                    &f::TORRENT_INCOMING_CONNECTIONS,
                    &[
                        ("route", session.route.as_str()),
                        ("transport", transport.as_str()),
                        ("result", end.as_str()),
                    ],
                    session.incoming.ends[*transport as usize][*end as usize],
                );
            }
        }
    }
    for session in open() {
        for transport in Transport::ALL {
            for cause in EncryptionEnd::ALL {
                out.sample(
                    &f::TORRENT_INCOMING_ENCRYPTION_FAILURES,
                    &[
                        ("route", session.route.as_str()),
                        ("transport", transport.as_str()),
                        ("cause", cause.as_str()),
                    ],
                    session.incoming.encryption[*transport as usize][*cause as usize],
                );
            }
        }
    }
    for session in open() {
        for transport in Transport::ALL {
            for held in Held::ALL {
                for ports in PortOrder::ALL {
                    for from in FromAddress::ALL {
                        let already = Already {
                            held: *held,
                            ports: *ports,
                            from: *from,
                        };
                        out.sample(
                            &f::TORRENT_INCOMING_ALREADY_CONNECTED,
                            &[
                                ("route", session.route.as_str()),
                                ("transport", transport.as_str()),
                                ("held", held.as_str()),
                                ("ports", ports.as_str()),
                                ("from", from.as_str()),
                            ],
                            session.incoming.already[*transport as usize][already.index()],
                        );
                    }
                }
            }
        }
    }
    for session in open() {
        out.sample(
            &f::TORRENT_UNCHOKE_SLOTS_HELD,
            &[("route", session.route.as_str())],
            session.unchoke_slots_held,
        );
    }
}

fn dht(out: &mut Encoder, routes: &[SessionSeries]) {
    let running = || {
        routes
            .iter()
            .filter(|session| session.open && session.dht.is_some())
    };
    for session in running() {
        for query in DhtQuery::ALL {
            out.sample(
                &f::TORRENT_DHT_QUERIES_SENT,
                &[("route", session.route.as_str()), ("type", query.as_str())],
                session.dht_counts.sent[*query as usize],
            );
        }
    }
    for session in running() {
        for query in DhtQuery::ALL {
            for end in DhtQueryEnd::ALL {
                out.sample(
                    &f::TORRENT_DHT_QUERY_RESULTS,
                    &[
                        ("route", session.route.as_str()),
                        ("type", query.as_str()),
                        ("result", end.as_str()),
                    ],
                    session.dht_counts.ended[*query as usize][*end as usize],
                );
            }
        }
    }
    for session in running() {
        for query in DhtQuery::ALL {
            out.sample(
                &f::TORRENT_DHT_QUERIES_RECEIVED,
                &[("route", session.route.as_str()), ("type", query.as_str())],
                session.dht_counts.received[*query as usize],
            );
        }
    }
    for session in running() {
        for why in DhtIgnored::ALL {
            out.sample(
                &f::TORRENT_DHT_IGNORED,
                &[("route", session.route.as_str()), ("reason", why.as_str())],
                session.dht_counts.ignored[*why as usize],
            );
        }
    }
    for session in running() {
        out.sample(
            &f::TORRENT_DHT_PEERS_FOUND,
            &[("route", session.route.as_str())],
            session.dht_counts.peers_found,
        );
    }
}

// The I2P DHT on each open route's I2P leg, while the leg carries one.
fn i2p_dht(out: &mut Encoder, routes: &[SessionSeries]) {
    let running = || {
        routes
            .iter()
            .filter(|session| session.open)
            .filter_map(|session| Some((session.route.as_str(), session.i2p_dht.as_ref()?)))
    };
    for (route, counts) in running() {
        out.sample(&f::TORRENT_I2P_DHT_NODES, &[("route", route)], counts.nodes);
    }
    type ByQuery = fn(&I2pDhtSnapshot) -> &[u64; DhtQuery::COUNT];
    let by_query: [(_, ByQuery); 3] = [
        (&f::TORRENT_I2P_DHT_QUERIES_SENT, |counts| &counts.sent),
        (&f::TORRENT_I2P_DHT_QUERIES_ANSWERED, |counts| {
            &counts.answered
        }),
        (&f::TORRENT_I2P_DHT_QUERIES_RECEIVED, |counts| {
            &counts.received
        }),
    ];
    for (family, read) in by_query {
        for (route, counts) in running() {
            let by_query = read(counts);
            for query in DhtQuery::ALL {
                out.sample(
                    family,
                    &[("route", route), ("type", query.as_str())],
                    by_query[*query as usize],
                );
            }
        }
    }
    for (route, counts) in running() {
        for why in I2pDhtDropped::ALL {
            out.sample(
                &f::TORRENT_I2P_DHT_DROPPED,
                &[("route", route), ("reason", why.as_str())],
                counts.dropped[*why as usize],
            );
        }
    }
    for (route, counts) in running() {
        out.sample(
            &f::TORRENT_I2P_DHT_LOOKUPS,
            &[("route", route)],
            counts.lookups,
        );
    }
    for (route, counts) in running() {
        out.sample(
            &f::TORRENT_I2P_DHT_PEERS_FOUND,
            &[("route", route)],
            counts.peers_found,
        );
    }
    for (route, counts) in running() {
        for why in I2pDhtBindFailed::ALL {
            out.sample(
                &f::TORRENT_I2P_DHT_BIND_FAILURES,
                &[("route", route), ("reason", why.as_str())],
                counts.bind_failed[*why as usize],
            );
        }
    }
}
