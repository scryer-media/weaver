// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::{
    collections::VecDeque,
    future::{pending, poll_fn},
    task::Waker,
    time::Duration,
};
use weaver_i2p_router::{AddressSource, BootstrapError, Outgoing, ReadFault, Received, SourceId};
use weaver_server_db::persistence::i2p::{Source, SourceKind};
use weaver_tunnel::{
    TunnelError,
    endpoint::{DatagramSocket, DatagramTransport},
    pipe::{DialError, DnsChoice, Inbound, Names, NamesSlot},
};

const REMOTE: ([u8; 4], u16) = ([8, 8, 4, 4], 4444);
const LAN: ([u8; 4], u16) = ([10, 23, 0, 1], 4444);

#[derive(Default)]
struct Wire {
    connect: bool,
    socks: bool,
    ipv6: bool,
    refuse_udp: bool,
    forwarding: Option<PortForwarding>,
    bound: Mutex<Vec<u16>>,
    udp_results: Mutex<VecDeque<io::Result<()>>>,
    rx: Mutex<VecDeque<(SocketAddr, Vec<u8>)>>,
    tx: Mutex<Vec<(SocketAddr, Vec<u8>)>>,
    tcp: Mutex<Vec<(String, Vec<IpAddr>)>>,
    purposes: Mutex<Vec<Purpose>>,
    pending_dial: Mutex<Option<tokio::sync::oneshot::Receiver<Dialed>>>,
    peers: Mutex<Vec<tokio::io::DuplexStream>>,
}

fn connected(peer: SocketAddr, stream: tokio::io::DuplexStream) -> Dialed {
    Dialed {
        stream: weaver_tunnel::pipe::DialedStream::Tunnel(Box::new(stream)),
        peer: Some(peer),
        source: None,
        path: Default::default(),
        outcome: Arc::default(),
        setup: None,
        read_mark: None,
    }
}

#[async_trait::async_trait]
impl DatagramSocket for Wire {
    async fn send_to(&self, bytes: &[u8], to: SocketAddr) -> io::Result<()> {
        if let Some(result) = self.udp_results.lock().unwrap().pop_front() {
            result?;
        }
        self.tx.lock().unwrap().push((to, bytes.to_vec()));
        Ok(())
    }
    async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        if let Some(result) = self.udp_results.lock().unwrap().pop_front() {
            result?;
        }
        let next = self.rx.lock().unwrap().pop_front();
        if let Some((from, bytes)) = next {
            let len = bytes.len().min(buf.len());
            buf[..len].copy_from_slice(&bytes[..len]);
            return Ok((len, from));
        }
        pending().await
    }
    fn local_addr(&self) -> Option<SocketAddr> {
        if self.ipv6 {
            return Some("[fd00::1]:4444".parse().unwrap());
        }
        (!self.socks).then(|| LAN.into())
    }
    fn link_mtu(&self) -> Option<u16> {
        Some(1360)
    }
    fn is_closed(&self) -> bool {
        false
    }
    async fn closed(&self) {
        pending().await
    }
}
struct Leg(Arc<Wire>);
#[async_trait::async_trait]
impl DatagramTransport for Leg {
    async fn bind(&self, addr: SocketAddr) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        assert_eq!(addr.port(), 0);
        assert!(addr.ip().is_unspecified());
        assert_eq!(addr.is_ipv6(), self.0.ipv6);
        if self.0.refuse_udp {
            return Err(weaver_tunnel::HopFault::Above("association refused".into()).engine());
        }
        Ok(self.0.clone())
    }
    async fn resolve(&self, _: &str) -> Result<Vec<IpAddr>, TunnelError> {
        panic!("unexpected datagram resolution")
    }
}
#[async_trait::async_trait]
impl Inbound for Leg {
    async fn listen(&self, _: u16, _: bool) -> Result<Box<dyn InboundListener>, TunnelError> {
        panic!()
    }
    fn forwarding(&self) -> PortForwarding {
        self.0.forwarding.unwrap()
    }
    async fn bind_datagrams(&self, port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        self.0.bound.lock().unwrap().push(port);
        Ok(self.0.clone())
    }
}
#[async_trait::async_trait]
impl Dialer for Leg {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        self.0.purposes.lock().unwrap().push(target.purpose.clone());
        self.0
            .tcp
            .lock()
            .unwrap()
            .push((target.host.clone(), target.addresses.clone()));
        let delayed = self.0.pending_dial.lock().unwrap().take();
        if let Some(reply) = delayed {
            return Ok(reply.await.unwrap());
        }
        if self.0.connect {
            let (stream, other) = tokio::io::duplex(8);
            self.0.peers.lock().unwrap().push(other);
            let peer = SocketAddr::new(target.addresses[0], target.port);
            return Ok(connected(peer, stream));
        }
        Err(DialError::Skipped(weaver_tunnel::Skip::NoDestination))
    }
    fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        Some(self)
    }
    fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
        self.0.forwarding.map(|_| self as Arc<dyn Inbound>)
    }
    fn budget(&self) -> Duration {
        Duration::from_secs(2)
    }
    fn describe(&self) -> String {
        "test".into()
    }
}

#[tokio::test]
async fn socks_udp_needs_a_live_association_and_accounts_for_its_control_stream() {
    let profile: crate::proxies::ProxyProfile = weaver_json::from_value(weaver_json::json!({
        "id":1, "name":"relay", "kind":"Socks5", "enabled":true, "host":"proxy.example",
        "port":1080, "tunnel_addresses":[], "mtu":1500, "timeout_seconds":5, "revision":1
    }))
    .unwrap();
    let bottom = Arc::new(weaver_tunnel::test_support::loopback::egress(
        1,
        Duration::from_secs(2),
    ));
    let route = Underlay::for_path(
        &bottom,
        &[1],
        &std::collections::HashMap::from([(1, profile)]),
        Default::default(),
    );
    let wire = |refuse_udp| {
        Arc::new(Wire {
            socks: true,
            refuse_udp,
            ..Default::default()
        })
    };
    let settings = weaver_server_db::persistence::i2p::Settings::default();
    let open = |wire| {
        Sockets::saved(
            Arc::new(Leg(wire)),
            RouteKey([2; 32]),
            Generation(1),
            &route,
            &settings,
        )
    };
    let refused = open(wire(true)).await.unwrap();
    assert_eq!(refused.account.held(), 0);
    assert!(refused.udp(Family::V4).await.unwrap().is_none());
    let relay = wire(false);
    let sockets = open(relay.clone()).await.unwrap();
    assert_eq!(sockets.account.held(), 2);
    assert_eq!(sockets.bound_port(), None);
    let caps = sockets.capabilities().borrow().clone();
    assert!(caps.ipv6.is_none());
    assert_eq!(caps.ipv4.unwrap().udp_payload_max, Some(1312));
    assert!(sockets.listen().await.unwrap().is_none());
    let udp = sockets.udp(Family::V4).await.unwrap().unwrap().value;
    let batch = [LAN, REMOTE].map(|to| Outgoing {
        to: to.into(),
        payload: b"via relay",
    });
    // An association has no local endpoint, so there is no port to tell.
    assert_eq!(sockets.bound_port(), None);
    assert_eq!(poll_fn(|cx| udp.poll_send(cx, &batch)).await.unwrap(), 2);
    assert_eq!(
        *relay.tx.lock().unwrap(),
        [(REMOTE.into(), b"via relay".to_vec())]
    );
    assert_eq!(sockets.account.held(), 2);
    sockets.revoke();
    assert_eq!(sockets.account.held(), 0);
    assert!(poll_fn(|cx| udp.poll_send(cx, &batch)).await.is_err());
    assert_eq!(relay.tx.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn saved_socket_count_is_shared_by_source_and_link_and_survives_rebuilds() {
    let key = RouteKey([3; 32]);
    let wire = Arc::new(Wire {
        connect: true,
        forwarding: Some(PortForwarding::Fixed(REMOTE.1)),
        ..Default::default()
    });
    let ledger = RouterSocketLedger::default();
    let route = Underlay::wireguard(1500, &["10.23.0.1/32".into()], ledger.clone());
    let mut settings = weaver_server_db::persistence::i2p::Settings::default();
    settings.router.limits.links = 8;
    settings.router.udp_links = 8;
    let account = ledger.account(key, settings.router.socket_ceiling());
    let open = |generation| {
        Sockets::saved(
            Arc::new(Leg(wire.clone())),
            key,
            Generation(generation),
            &route,
            &settings,
        )
    };
    let first = open(1).await.unwrap();
    let second = open(2).await.unwrap();
    assert_eq!(account.held(), 2); // each prepared one datagram socket
    let target = Target {
        host: "source.example".into(),
        port: 443,
        purpose: Purpose::Outbound,
        addresses: vec![SocketAddr::from(REMOTE).ip()],
    };
    let source = first.dial(&target).await.unwrap().into_observed_stream();
    let mut streams = Vec::new();
    for _ in 3..settings.router.socket_ceiling() {
        streams.push(second.connect(REMOTE.into()).await.unwrap());
    }
    assert_eq!(account.held(), 20);
    assert_eq!(ledger.account(RouteKey([4; 32]), 20).held(), 0);
    assert!(first.dial(&target).await.is_err());
    assert!(second.connect(REMOTE.into()).await.is_err());
    assert_eq!(wire.tcp.lock().unwrap().len(), 18);
    drop(source);
    assert_eq!(account.held(), 19);
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut link = first.connect(REMOTE.into()).await.unwrap();
    let mut other = wire.peers.lock().unwrap().pop().unwrap();
    let mut stale = wire.peers.lock().unwrap().pop().unwrap();
    stale.write_all(b"old").await.unwrap();
    assert_eq!(account.held(), 20);
    second.revoke();
    assert_eq!(account.held(), 2);
    let stale_link = &mut streams.last_mut().unwrap().value;
    assert!(stale_link.write_all(b"stale").await.is_err());
    assert!(stale_link.read_u8().await.is_err());
    assert_eq!(stale.read(&mut [0]).await.unwrap(), 0);
    link.value.write_all(b"+").await.unwrap();
    assert_eq!(other.read_u8().await.unwrap(), b'+');
    first.revoke();
    assert_eq!(account.held(), 0);
    assert_eq!(other.read(&mut [0]).await.unwrap(), 0);
    assert!(link.value.write_all(b"old").await.is_err());
    drop((link, streams));
    assert_eq!(account.held(), 0);
}

#[tokio::test]
async fn saved_endpoint_must_belong_to_this_route_and_match_its_forwarding() {
    use weaver_server_db::persistence::i2p::{Reachability, Settings};
    let key = RouteKey([3; 32]);
    let mut settings = Settings::default();
    settings.router.ipv6 = true;
    settings.router.relay = Some(weaver_i2p_router::relay::Options {
        family: Family::V4,
        ..Default::default()
    });
    assert!(saved::policy(&settings, key, None).is_err());
    settings.public_endpoint = Some((key, REMOTE.into()));
    assert_eq!(
        saved::policy(&settings, key, None).unwrap(),
        Some((REMOTE.into(), AddressSource::Configured))
    );
    settings.listen_port = Some(12345);
    assert!(saved::policy(&settings, key, None).is_err());
    settings.listen_port = Some(REMOTE.1);
    assert!(saved::policy(&settings, RouteKey([4; 32]), None).is_err());
    for forward in [PortForwarding::None, PortForwarding::Fixed(12345)] {
        assert!(saved::policy(&settings, key, Some(forward)).is_err());
    }
    let ledger = RouterSocketLedger::default();
    let route = Underlay::wireguard(1500, &["10.23.0.1/32".into()], ledger.clone());
    let account = ledger.account(key, settings.router.socket_ceiling());
    let wire = Arc::new(Wire {
        forwarding: Some(PortForwarding::Fixed(REMOTE.1)),
        ..Default::default()
    });
    let stage = Arc::new(Leg(wire.clone()));
    let sockets = Sockets::saved(stage.clone(), key, Generation(1), &route, &settings)
        .await
        .unwrap();
    let caps = sockets.capabilities().borrow().clone();
    assert!(caps.ipv6.is_none());
    assert_eq!(
        caps.ipv4,
        Some(FamilyCaps {
            udp_payload_max: Some(1332),
            inbound: Some((REMOTE.into(), AddressSource::Forwarded)),
        })
    );
    assert_eq!(account.held(), 1);
    let _held = sockets.udp(Family::V4).await.unwrap().unwrap();
    assert_eq!(account.held(), 1);
    assert_eq!(*wire.bound.lock().unwrap(), [REMOTE.1]);
    sockets.revoke();
    assert_eq!(account.held(), 0);
    settings.reachability = Reachability::Firewalled;
    assert!(
        Sockets::saved(stage.clone(), key, Generation(2), &route, &settings)
            .await
            .is_err()
    );
    settings.router.relay = None;
    let hidden = Sockets::saved(stage, key, Generation(3), &route, &settings)
        .await
        .unwrap();
    assert!(
        hidden
            .capabilities()
            .borrow()
            .ipv4
            .as_ref()
            .unwrap()
            .inbound
            .is_none()
    );
    assert_eq!(*wire.bound.lock().unwrap(), [REMOTE.1, 0]);
    assert_eq!(account.held(), 1);
    drop(hidden);
    assert_eq!(account.held(), 0);
}

#[tokio::test]
async fn losing_the_required_family_releases_an_already_prepared_socket() {
    let key = RouteKey([4; 32]);
    let ledger = RouterSocketLedger::default();
    let route = Underlay::wireguard(
        1500,
        &["10.23.0.1/32".into(), "fd00::1/128".into()],
        ledger.clone(),
    );
    let mut settings = weaver_server_db::persistence::i2p::Settings::default();
    settings.router.ipv4 = true;
    settings.router.ipv6 = true;
    settings.router.relay = Some(weaver_i2p_router::relay::Options {
        family: Family::V6,
        ..Default::default()
    });
    let endpoint = "[2606:4700:4700::1111]:4444".parse().unwrap();
    settings.public_endpoint = Some((key, endpoint));
    let account = ledger.account(key, settings.router.socket_ceiling());
    // The saved interface has both families. Its carrier hands back only
    // IPv4 sockets, even for the required IPv6 forwarded port.
    let wire = Arc::new(Wire {
        forwarding: Some(PortForwarding::Fixed(REMOTE.1)),
        ..Default::default()
    });
    let result = Sockets::saved(
        Arc::new(Leg(wire.clone())),
        key,
        Generation(1),
        &route,
        &settings,
    )
    .await;
    assert!(matches!(result, Err(saved::Unfit::Unopened)));
    assert_eq!(*wire.bound.lock().unwrap(), [0, REMOTE.1]);
    assert_eq!(account.held(), 0);
    assert_eq!(Arc::strong_count(&wire), 1);
    assert!(wire.tcp.lock().unwrap().is_empty());
    assert!(wire.tx.lock().unwrap().is_empty());
}

fn fixture(max: u16) -> (Arc<Sockets>, Arc<Wire>) {
    let wire = Arc::new(Wire::default());
    let v4 = FamilyCaps {
        udp_payload_max: Some(max),
        inbound: Some((REMOTE.into(), AddressSource::Forwarded)),
    };
    let sockets = Sockets::new(
        Arc::new(Leg(wire.clone())),
        RouteKey([1; 32]),
        Generation(1),
        Some(v4),
        None,
    );
    (sockets, wire)
}

// A dial the route could not open reaches the router with its cause,
// typed, under an I/O kind of its own; so does a full socket ledger and a
// failure of the inner listener.
#[tokio::test]
async fn a_failed_dial_keeps_its_cause_to_the_router() {
    struct Failing(Mutex<VecDeque<DialError>>);
    #[async_trait::async_trait]
    impl Dialer for Failing {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            Err(self.0.lock().unwrap().pop_front().unwrap())
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(2)
        }
        fn describe(&self) -> String {
            "test".into()
        }
    }
    let cases = [
        (
            DialError::Refused(ErrorKind::ConnectionRefused.into()),
            RouteFault::PeerRefused,
        ),
        (
            DialError::Destination(ErrorKind::HostUnreachable.into()),
            RouteFault::PeerUnreachable,
        ),
        (DialError::SessionBudget, RouteFault::Capacity),
        (
            DialError::Skipped(weaver_tunnel::Skip::LegStreamLimit),
            RouteFault::Capacity,
        ),
        (
            DialError::Skipped(weaver_tunnel::Skip::LegRevoked),
            RouteFault::Down,
        ),
        (
            DialError::Skipped(weaver_tunnel::Skip::RungsUnavailable),
            RouteFault::NoPath,
        ),
        (
            DialError::Egress(ErrorKind::AddrNotAvailable.into()),
            RouteFault::Egress,
        ),
        (
            DialError::Fatal(TunnelError::Http3ProxyStatus { status: 407 }),
            RouteFault::ProxyRefused,
        ),
        (
            DialError::Timeout {
                stage: weaver_tunnel::pipe::TimedOut::Stage("connect".into()),
            },
            RouteFault::TimedOut,
        ),
    ];
    let faults: Vec<RouteFault> = cases.iter().map(|(_, fault)| *fault).collect();
    let dialer = Arc::new(Failing(Mutex::new(
        cases.into_iter().map(|(error, _)| error).collect(),
    )));
    let sockets = Sockets::new(
        dialer,
        RouteKey([1; 32]),
        Generation(1),
        Some(FamilyCaps::default()),
        None,
    );
    for fault in faults {
        let Err(error) = sockets.connect(REMOTE.into()).await else {
            panic!("the dial fails");
        };
        assert_eq!(error, fault);
        assert_eq!(sockets.account.held(), 0);
    }
    let Err(error) = sockets.connect(LAN.into()).await else {
        panic!("a private address is refused");
    };
    assert_eq!(error, RouteFault::Refused);

    let key = RouteKey([2; 32]);
    let full = Sockets::on_route(
        Arc::new(Failing(Mutex::default())),
        key,
        Generation(1),
        Some(FamilyCaps::default()),
        None,
        RouterSocketLedger::default().account(key, 0),
        0,
    );
    let Err(error) = full.connect(REMOTE.into()).await else {
        panic!("a full ledger refuses");
    };
    assert_eq!(error, RouteFault::Ledger);
    full.revoke();
    let Err(error) = full.connect(REMOTE.into()).await else {
        panic!("a revoked route refuses");
    };
    assert_eq!(error, RouteFault::Down);

    let full_tunnel = TunnelError::AtCapacity {
        open: 1,
        freed: Default::default(),
    };
    assert!(matches!(
        inner_accept(full_tunnel),
        AcceptError::Route(RouteFault::Capacity)
    ));
    assert!(matches!(
        inner_accept(TunnelError::Http3ProxyStatus { status: 403 }),
        AcceptError::Route(RouteFault::ProxyRefused)
    ));
}

#[tokio::test]
async fn revocation_beats_a_successful_dial_waiting_to_be_collected() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (sockets, wire) = fixture(1332);
    let (complete, reply) = tokio::sync::oneshot::channel();
    *wire.pending_dial.lock().unwrap() = Some(reply);
    let mut opening = sockets.connect(REMOTE.into());
    assert!(
        opening
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(sockets.account.held(), 1);
    assert_eq!(wire.tcp.lock().unwrap().len(), 1);

    // Leave a successful open and unread bytes queued until after cutover.
    let (stream, mut peer) = tokio::io::duplex(8);
    peer.write_all(b"old").await.unwrap();
    assert!(complete.send(connected(REMOTE.into(), stream)).is_ok());
    sockets.revoke();
    assert!(opening.await.is_err());
    assert_eq!(sockets.account.held(), 0);
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    assert!(peer.write_all(b"old").await.is_err());
    assert!(sockets.routed(b"old result").is_err());
}

#[tokio::test]
async fn retained_ports_and_verified_observations_are_generation_bound() {
    let (mut sockets, _) = fixture(1332);
    let provider = Arc::get_mut(&mut sockets).unwrap();
    provider.direct_port = Some(OnceLock::new());
    provider.discover = Some(Family::V4);
    assert!(sockets.discovering_endpoint());
    sockets.retain_port(REMOTE.1);
    sockets.retain_port(REMOTE.1 + 1);
    let caps = sockets.capabilities().borrow().ipv4.clone().unwrap();
    assert_eq!(sockets.bind_port(&caps), REMOTE.1);
    for rejected in [
        ([127, 0, 0, 1], REMOTE.1).into(),
        ([192, 168, 1, 1], REMOTE.1).into(),
        (REMOTE.0, REMOTE.1 + 1).into(),
        ([0x2606, 0x4700, 0x4700, 0, 0, 0, 0, 1], REMOTE.1).into(),
    ] {
        sockets.verified_endpoint(rejected);
        assert!(sockets.next_endpoint().is_none());
        assert!(sockets.check().is_ok());
    }
    sockets.verified_endpoint(REMOTE.into());
    assert_eq!(sockets.next_endpoint(), Some(REMOTE.into()));
    assert!(sockets.check().is_err());
    sockets.verified_endpoint(([1, 1, 1, 1], REMOTE.1).into());
    assert_eq!(sockets.next_endpoint(), Some(REMOTE.into()));

    let (mut explicit, _) = fixture(1332);
    Arc::get_mut(&mut explicit).unwrap().direct_port = Some(OnceLock::from(12345));
    explicit.retain_port(REMOTE.1);
    assert_eq!(explicit.bind_port(&caps), 12345);
    explicit.verified_endpoint(([1, 1, 1, 1], 12345).into());
    assert!(explicit.next_endpoint().is_none());
    assert!(explicit.check().is_ok());
}

#[tokio::test]
async fn the_bound_port_is_told_only_while_the_open_sockets_share_one() {
    struct Held(Option<u16>);
    impl Bound for Held {
        fn port(&self) -> Option<u16> {
            self.0
        }
        fn close(&self) {}
    }
    let (sockets, _) = fixture(1332);
    assert_eq!(sockets.bound_port(), None);
    let udp = sockets.udp(Family::V4).await.unwrap().unwrap();
    assert_eq!(sockets.bound_port(), Some(REMOTE.1));
    let same: Arc<dyn Bound> = Arc::new(Held(Some(REMOTE.1)));
    sockets.register(0, same.clone()).unwrap();
    assert_eq!(sockets.bound_port(), Some(REMOTE.1));
    let other: Arc<dyn Bound> = Arc::new(Held(Some(REMOTE.1 + 1)));
    sockets.register(2, other.clone()).unwrap();
    assert_eq!(sockets.bound_port(), None);
    drop((other, same));
    assert_eq!(sockets.bound_port(), Some(REMOTE.1));
    drop(udp);
    assert_eq!(sockets.bound_port(), None);

    // Any free port is told as the one the socket got.
    let chosen = Sockets::new(
        Arc::new(weaver_tunnel::test_support::loopback::egress(
            1,
            Duration::from_secs(1),
        )),
        RouteKey([1; 32]),
        Generation(1),
        Some(FamilyCaps {
            udp_payload_max: Some(1280),
            inbound: None,
        }),
        None,
    );
    let _udp = chosen.udp(Family::V4).await.unwrap().unwrap();
    assert!(chosen.bound_port().is_some_and(|port| port != 0));
    chosen.revoke();
    assert_eq!(chosen.bound_port(), None);
}

// The router dials its links as its own, so none asks its host for the send
// buffer the settings give torrent peers.
#[tokio::test]
async fn a_link_is_dialled_as_the_routers_own_and_asks_for_no_send_buffer() {
    use weaver_tunnel::send_buffer::{send_bytes, set_torrent_send_bytes};

    let wire = Arc::new(Wire {
        connect: true,
        ..Default::default()
    });
    let sockets = Sockets::new(
        Arc::new(Leg(wire.clone())),
        RouteKey([1; 32]),
        Generation(1),
        Some(FamilyCaps::default()),
        None,
    );
    set_torrent_send_bytes(16 * 1024 * 1024);
    let _link = sockets.connect(REMOTE.into()).await.unwrap();
    let purposes = wire.purposes.lock().unwrap();
    assert!(
        matches!(purposes[..], [Purpose::I2pRouterLink]),
        "{purposes:?}"
    );
    assert_eq!(send_bytes(&purposes[0]), None);
    assert!(send_bytes(&Purpose::Torrent).is_some());
}

#[tokio::test]
async fn ipv6_only_admits_public_unscoped_unicast_on_both_transports() {
    let wire = Arc::new(Wire {
        connect: true,
        ipv6: true,
        ..Default::default()
    });
    let sockets = Sockets::new(
        Arc::new(Leg(wire.clone())),
        RouteKey([2; 32]),
        Generation(4),
        None,
        Some(FamilyCaps {
            udp_payload_max: Some(1312),
            inbound: None,
        }),
    );
    let udp = sockets.udp(Family::V6).await.unwrap().unwrap().value;
    let peer: SocketAddr = "[2606:4700:4700::1111]:4444".parse().unwrap();
    let mut batch = Vec::new();
    for address in [
        "[::]:4444",
        "[::1]:4444",
        "[fd00::1]:4444",
        "[fe80::1]:4444",
        "[ff02::1]:4444",
        "[2001:db8::1]:4444",
        "[2002:808:404::1]:4444",
        "[::ffff:8.8.4.4]:4444",
        "[2606:4700:4700::1111%2]:4444",
        "[2606:4700:4700::1111]:0",
        "8.8.4.4:4444",
    ] {
        let to = address.parse().unwrap();
        assert!(matches!(
            sockets.connect(to).await,
            Err(RouteFault::Refused)
        ));
        batch.push(Outgoing {
            to,
            payload: b"old",
        });
        wire.rx.lock().unwrap().push_back((to, vec![0]));
    }
    assert!(wire.tcp.lock().unwrap().is_empty());
    let stream = sockets.connect(peer).await.unwrap();
    assert_eq!(stream.generation, Generation(4));
    assert_eq!(
        *wire.tcp.lock().unwrap(),
        [(peer.ip().to_string(), vec![peer.ip()])]
    );
    batch.push(Outgoing {
        to: peer,
        payload: b"ok",
    });
    assert_eq!(
        poll_fn(|cx| udp.poll_send(cx, &batch)).await.unwrap(),
        batch.len()
    );
    assert_eq!(*wire.tx.lock().unwrap(), [(peer, b"ok".to_vec())]);
    wire.rx.lock().unwrap().push_back((peer, vec![1]));
    let mut received = [0];
    let mut meta = [Received {
        from: LAN.into(),
        len: 0,
    }];
    assert_eq!(
        poll_fn(|cx| udp.poll_recv(cx, &mut [&mut received], &mut meta))
            .await
            .unwrap(),
        1
    );
    assert_eq!(meta[0], Received { from: peer, len: 1 });
    assert_eq!(received, [1]);
    wire.rx.lock().unwrap().push_back((peer, vec![2]));
    sockets.revoke();
    assert!(
        poll_fn(|cx| udp.poll_recv(cx, &mut [&mut received], &mut meta))
            .await
            .is_err()
    );
    assert_eq!(received, [1]);
    assert_eq!(wire.rx.lock().unwrap().len(), 1);
    assert_eq!(sockets.account.held(), 0);
}

#[tokio::test]
async fn udp_send_preserves_the_prefix_and_stops_both_directions() {
    let (sockets, wire) = fixture(1332);
    let udp = sockets.udp(Family::V4).await.unwrap().unwrap().value;
    let peer = SocketAddr::from(REMOTE);
    let batch = [b"one", b"two", b"end"].map(|payload| Outgoing { to: peer, payload });
    let waiter = Arc::<Signal>::default();
    let waker = Waker::from(waiter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut meta = [Received { len: 0, from: peer }];
    let mut buf = [0; 3];
    assert!(
        udp.poll_recv(&mut cx, &mut [&mut buf], &mut meta)
            .is_pending()
    );
    wire.udp_results.lock().unwrap().extend([
        Ok(()),
        Err(ErrorKind::ConnectionRefused.into()),
        Err(ErrorKind::BrokenPipe.into()),
    ]);
    assert!(matches!(udp.poll_send(&mut cx, &batch), Poll::Ready(Ok(2))));
    assert!(waiter.awake());
    assert!(
        matches!(udp.poll_send(&mut cx,&batch[2..]),Poll::Ready(Err(weaver_i2p_router::SendError::Socket(e))) if e.kind()==ErrorKind::BrokenPipe)
    );
    assert!(
        matches!(udp.poll_recv(&mut cx,&mut [&mut buf],&mut meta),Poll::Ready(Err(e)) if e.kind()==ErrorKind::BrokenPipe)
    );
    assert_eq!(*wire.tx.lock().unwrap(), [(peer, b"one".to_vec())]);
}

#[tokio::test]
async fn udp_receive_yields_after_refusals_and_preserves_the_prefix() {
    let (sockets, wire) = fixture(1332);
    let udp = sockets.udp(Family::V4).await.unwrap().unwrap().value;
    let peer = SocketAddr::from(REMOTE);
    wire.rx
        .lock()
        .unwrap()
        .extend([(peer, vec![1, 2]), (peer, vec![3, 4])]);
    wire.udp_results.lock().unwrap().extend(
        (0..64)
            .map(|_| Err(ErrorKind::ConnectionRefused.into()))
            .chain([
                Ok(()),
                Err(ErrorKind::InvalidData.into()),
                Err(ErrorKind::NetworkDown.into()),
            ]),
    );
    let mut meta = [Received { len: 0, from: peer }; 2];
    let mut bytes = [[0; 2]; 2];
    let mut into = bytes.each_mut().map(|b| b.as_mut_slice());
    let waiter = Arc::<Signal>::default();
    let waker = Waker::from(waiter.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(udp.poll_recv(&mut cx, &mut into, &mut meta).is_pending());
    assert!(waiter.awake());
    assert!(matches!(
        udp.poll_recv(&mut cx, &mut into, &mut meta),
        Poll::Ready(Ok(1))
    ));
    assert_eq!(meta[0], Received { len: 2, from: peer });
    assert_eq!(into[0], [1, 2]);
    assert!(
        matches!(udp.poll_recv(&mut cx,&mut into,&mut meta),Poll::Ready(Err(e)) if e.kind()==ErrorKind::NetworkDown)
    );
    assert_eq!(wire.rx.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn route_limits_and_address_checks_apply_to_control_too() {
    assert_eq!(payload(Family::V6, 1279), None);
    assert_eq!(payload(Family::V6, 1280), Some(1232));
    assert_eq!(payload(Family::V4, 1279), None);
    assert_eq!(payload(Family::V4, 1280), Some(1252));
    assert_eq!(payload(Family::V6, 1328), Some(1280));
    assert_eq!(payload(Family::V4, 1360), Some(1332));
    let (sockets, wire) = fixture(1332);
    assert!(sockets.listen().await.unwrap().is_none());
    assert!(sockets.udp(Family::V6).await.unwrap().is_none());
    let (oversized, _) = fixture(1333);
    assert!(oversized.udp(Family::V4).await.is_err());
    assert_eq!(oversized.account.held(), 0);
    let udp = sockets.udp(Family::V4).await.unwrap().unwrap().value;
    assert!(sockets.udp(Family::V4).await.is_err());
    assert_eq!(sockets.account.held(), 1);
    let peer = SocketAddr::from(REMOTE);
    let mut batch = Vec::new();
    for to in [
        LAN.into(),
        ([127, 0, 0, 1], 1).into(),
        ([192, 0, 2, 7], 7).into(),
        ([8, 8, 8, 8], 0).into(),
        "[::ffff:8.8.8.8]:7".parse().unwrap(),
        ([224, 1, 1, 1], 7).into(),
    ] {
        assert!(!admitted(to, Family::of(&to)));
        assert!(sockets.connect(to).await.is_err());
        batch.push(Outgoing {
            to,
            payload: b"control",
        });
    }
    batch.push(Outgoing {
        to: peer,
        payload: &[0; 1333],
    });
    batch.push(Outgoing {
        to: peer,
        payload: b"data",
    });
    assert_eq!(
        poll_fn(|cx| udp.poll_send(cx, &batch)).await.unwrap(),
        batch.len()
    );
    assert_eq!(*wire.tx.lock().unwrap(), [(peer, b"data".to_vec())]);
    assert!(sockets.connect(peer).await.is_err());
    assert_eq!(
        *wire.tcp.lock().unwrap(),
        [(peer.ip().to_string(), vec![peer.ip()])]
    );
    wire.rx.lock().unwrap().extend([
        (LAN.into(), vec![1]),
        (peer, vec![2; 2000]),
        (peer, vec![3; 9]),
        (peer, vec![4; 8]),
    ]);
    let mut bytes = [0; 8];
    let mut meta = [Received {
        len: 0,
        from: LAN.into(),
    }];
    assert_eq!(
        poll_fn(|cx| udp.poll_recv(cx, &mut [&mut bytes], &mut meta))
            .await
            .unwrap(),
        1
    );
    assert_eq!(bytes, [4; 8]);
    assert_eq!(meta[0], Received { len: 8, from: peer });
    let caps = sockets.capabilities();
    let waiter = Arc::<Signal>::default();
    let waker = Waker::from(waiter.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(
        udp.poll_recv(&mut cx, &mut [&mut bytes], &mut meta)
            .is_pending()
    );
    sockets.revoke();
    assert_eq!(sockets.account.held(), 0);
    assert!(waiter.awake());
    assert_eq!(caps.borrow().generation, Generation(2));
    assert!(caps.borrow().route.is_none());
    assert!(matches!(
        udp.poll_recv(&mut cx, &mut [&mut bytes], &mut meta),
        Poll::Ready(Err(_))
    ));
    assert!(matches!(
        udp.poll_send(&mut cx, &batch),
        Poll::Ready(Err(_))
    ));
    assert!(sockets.connect(peer).await.is_err());
    assert_eq!(wire.tcp.lock().unwrap().len(), 1);
    assert_eq!(wire.tx.lock().unwrap().len(), 1);
}

#[derive(Default)]
struct Signal(std::sync::atomic::AtomicBool);

impl Signal {
    fn awake(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl std::task::Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

#[tokio::test]
async fn only_the_forwarded_port_is_bound_and_revocation_wakes_accept_and_connect() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[derive(Clone, Default)]
    struct Fixed(Arc<Mutex<VecDeque<Result<Dialed, TunnelError>>>>);
    #[async_trait::async_trait]
    impl InboundListener for Fixed {
        fn local_addr(&self) -> SocketAddr {
            LAN.into()
        }
        async fn accept(&self) -> Result<Dialed, TunnelError> {
            if let Some(dialed) = self.0.lock().unwrap().pop_front() {
                return dialed;
            }
            pending().await
        }
    }
    #[async_trait::async_trait]
    impl Inbound for Fixed {
        async fn listen(
            &self,
            port: u16,
            forwarded: bool,
        ) -> Result<Box<dyn InboundListener>, TunnelError> {
            assert!(forwarded);
            assert_eq!(port, REMOTE.1);
            Ok(Box::new(self.clone()))
        }
        fn forwarding(&self) -> PortForwarding {
            PortForwarding::Fixed(REMOTE.1)
        }
        async fn bind_datagrams(&self, _: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
            panic!()
        }
    }
    #[async_trait::async_trait]
    impl Dialer for Fixed {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            pending().await
        }
        fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
            Some(self)
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "test".into()
        }
    }
    let fixed = Arc::new(Fixed::default());
    let route = |addr| {
        Sockets::new(
            fixed.clone(),
            RouteKey([1; 32]),
            Generation(1),
            Some(FamilyCaps {
                udp_payload_max: None,
                inbound: Some((addr, AddressSource::Forwarded)),
            }),
            None,
        )
    };
    assert!(
        route((REMOTE.0, 1234).into())
            .listen()
            .await
            .unwrap()
            .is_none()
    );
    assert!(route(LAN.into()).listen().await.unwrap().is_none());
    let sockets = route(REMOTE.into());
    let listener = sockets.listen().await.unwrap().unwrap().value;
    let (private, mut refused) = tokio::io::duplex(8);
    let (public, mut remote) = tokio::io::duplex(8);
    let full = || TunnelError::AtCapacity {
        open: 1,
        freed: Default::default(),
    };
    fixed.0.lock().unwrap().extend([
        Err(full()),
        Ok(connected(LAN.into(), private)),
        Ok(connected(REMOTE.into(), public)),
        Err(weaver_tunnel::HopFault::Above("listener failed".into()).engine()),
    ]);
    // A full tunnel leaves the listener open, and frees its socket.
    let failed = listener.accept().await.err().unwrap();
    assert!(matches!(failed, AcceptError::Route(RouteFault::Capacity)));
    assert_eq!(sockets.account.held(), 1);
    let (mut stream, from) = listener.accept().await.unwrap();
    assert_eq!(from, SocketAddr::from(REMOTE));
    assert_eq!(refused.read(&mut [0]).await.unwrap(), 0);
    stream.write_all(b"+").await.unwrap();
    assert_eq!(remote.read_u8().await.unwrap(), b'+');
    assert_eq!(sockets.account.held(), 2);
    // Any other failure of the inner listener ends it, so the router binds
    // another rather than retrying a dead one.
    let dead = listener.accept().await.err().unwrap();
    assert!(matches!(
        dead,
        AcceptError::Route(fault) if !matches!(fault, RouteFault::Capacity | RouteFault::Ledger)
    ));
    assert_eq!(sockets.account.held(), 2);
    drop(stream);
    assert_eq!(sockets.account.held(), 1);
    let mut cancelled = sockets.connect(REMOTE.into());
    assert!(
        cancelled
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(sockets.account.held(), 2);
    drop(cancelled);
    assert_eq!(sockets.account.held(), 1);
    let mut dial = sockets.connect(REMOTE.into());
    let mut accept = listener.accept();
    let dialing = Arc::<Signal>::default();
    let accepting = Arc::<Signal>::default();
    let dial_waker = Waker::from(dialing.clone());
    let accept_waker = Waker::from(accepting.clone());
    assert!(
        dial.as_mut()
            .poll(&mut Context::from_waker(&dial_waker))
            .is_pending()
    );
    assert!(
        accept
            .as_mut()
            .poll(&mut Context::from_waker(&accept_waker))
            .is_pending()
    );
    assert!(!dialing.awake() && !accepting.awake());
    assert_eq!(sockets.account.held(), 3);
    sockets.revoke();
    assert!(dialing.awake() && accepting.awake());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(dial.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
    let Poll::Ready(Err(revoked)) = accept.as_mut().poll(&mut cx) else {
        panic!("accept outlived revocation")
    };
    assert!(matches!(revoked, AcceptError::Route(RouteFault::Down)));
    assert_eq!(sockets.account.held(), 0);
}

#[tokio::test]
async fn only_accepted_uploads_and_https_sources_are_available() {
    let (sockets, _) = fixture(1332);
    let names = Arc::new(NamesSlot::new(Names::new(DnsChoice::System, None)));
    let source = |kind, location: &str| Source {
        id: SourceId(4),
        kind,
        location: location.to_owned(),
        operator: None,
    };
    let paths = [
        "https://SOURCE.example/seeds/",
        "https://source.example.:8443/other/",
        "https://second.example/",
    ]
    .into_iter()
    .enumerate()
    .map(|(index, url)| Source {
        id: SourceId(index as u32 + 1),
        ..source(SourceKind::Https, url)
    })
    .collect();
    let paths = sockets.bootstrap(names.clone(), paths).unwrap();
    assert_eq!(paths.group(SourceId(1)), paths.group(SourceId(2)));
    assert_ne!(paths.group(SourceId(1)), paths.group(SourceId(3)));
    // Two hosts that declare one operator are one; a host with no label is
    // its own, and a label shared through a host joins both groups.
    let labelled = [
        ("https://reseed-fr.i2pd.xyz/", Some("r4sas")),
        ("https://reseed-pl.i2pd.xyz/", Some("r4sas")),
        ("https://reseed.example/", None),
        ("https://other.example/", Some("other")),
        ("https://third.example/", Some("third")),
        ("https://other.example:8443/", Some("third")),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, (url, operator))| Source {
        id: SourceId(index as u32 + 1),
        operator: operator.map(Into::into),
        ..source(SourceKind::Https, url)
    })
    .collect();
    let labelled = sockets.bootstrap(names.clone(), labelled).unwrap();
    let group = |id| labelled.group(SourceId(id));
    assert_eq!(group(1), group(2));
    assert_ne!(group(1), group(3));
    assert_ne!(group(1), group(4));
    assert_ne!(group(3), group(4));
    assert_eq!(group(4), group(5));
    assert_eq!(group(4), group(6));
    assert_eq!(
        labelled.sources(),
        (1..=6).map(SourceId).collect::<Vec<_>>()
    );
    for url in [
        "http://example.org/",
        "https://10.0.0.1/",
        "https://bad.i2p/",
        "https://example.org/?token=1",
        "https://user@example.org/",
    ] {
        assert!(
            sockets
                .bootstrap(names.clone(), vec![source(SourceKind::Https, url)])
                .is_err()
        );
    }
    let upload = |id, location: &str| Source {
        id: SourceId(id),
        ..source(SourceKind::Upload, location)
    };
    let digest = "a".repeat(64);
    for refused in [upload(4, &digest), upload(0, "/etc/hosts")] {
        assert!(sockets.bootstrap(names.clone(), vec![refused]).is_err());
    }
    let port = sockets.bootstrap(names, vec![upload(0, &digest)]).unwrap();
    assert_eq!(port.sources(), vec![SourceId(0)]);
    assert!(matches!(
        port.fetch(SourceId(2), 32).await,
        Err(BootstrapError::UnknownSource)
    ));
    // Its bytes are only ever the store's.
    assert!(matches!(
        port.fetch(SourceId(0), 32).await,
        Err(BootstrapError::Read(ReadFault::NoStore))
    ));
    sockets.revoke();
    assert!(matches!(
        port.fetch(SourceId(0), 32).await,
        Err(BootstrapError::RouteDown)
    ));
}

#[test]
fn a_failed_random_source_is_recorded_and_returned_without_a_panic() {
    let failed = std::sync::atomic::AtomicBool::new(false);
    let mut bytes = [7; 32];
    assert!(draw(|_| Err(getrandom::Error::UNEXPECTED), &failed, &mut bytes).is_err());
    assert!(failed.load(Ordering::Acquire));
    let fresh = std::sync::atomic::AtomicBool::new(false);
    draw(getrandom::fill, &fresh, &mut bytes).unwrap();
    assert!(!fresh.load(Ordering::Acquire));
    // The production source draws, and has not failed in this process.
    let mut env = SystemEnv::new(Default::default());
    env.check_random().unwrap();
    assert!(!env.random_failed());
}

#[test]
fn a_failed_random_source_refuses_every_later_check_though_a_draw_would_succeed() {
    let failed = std::sync::atomic::AtomicBool::new(false);
    check(getrandom::fill, &failed).unwrap();
    assert!(check(|_| Err(getrandom::Error::UNEXPECTED), &failed).is_err());
    assert!(failed.load(Ordering::Acquire));
    let mut drawn = false;
    let again = check(
        |bytes| {
            drawn = true;
            getrandom::fill(bytes)
        },
        &failed,
    );
    assert!(again.is_err());
    assert!(!drawn);
    assert!(failed.load(Ordering::Acquire));
}
