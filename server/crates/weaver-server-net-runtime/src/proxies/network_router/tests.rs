// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::{
    collections::VecDeque,
    future::{pending, poll_fn},
    task::Waker,
    time::Duration,
};
use weaver_i2p_router::{AddressSource, BootstrapError, Outgoing, Received, SourceId};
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
    forwarding: Option<PortForwarding>,
    bound: Mutex<Vec<u16>>,
    rx: Mutex<VecDeque<(SocketAddr, Vec<u8>)>>,
    tx: Mutex<Vec<(SocketAddr, Vec<u8>)>>,
    tcp: Mutex<Vec<(String, Vec<IpAddr>)>>,
}

#[async_trait::async_trait]
impl DatagramSocket for Wire {
    async fn send_to(&self, bytes: &[u8], to: SocketAddr) -> io::Result<()> {
        self.tx.lock().unwrap().push((to, bytes.to_vec()));
        Ok(())
    }
    async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let next = self.rx.lock().unwrap().pop_front();
        if let Some((from, bytes)) = next {
            let len = bytes.len().min(buf.len());
            buf[..len].copy_from_slice(&bytes[..len]);
            return Ok((len, from));
        }
        pending().await
    }
    fn local_addr(&self) -> Option<SocketAddr> {
        Some(LAN.into())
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
        assert_eq!(addr, SocketAddr::from(([0; 4], 0)));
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
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        self.0
            .tcp
            .lock()
            .unwrap()
            .push((target.host.clone(), target.addresses.clone()));
        Err(DialError::Skipped("test dial recorded".into()))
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
    let route = Underlay::wireguard(1500, &["10.23.0.1/32".into()]);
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
            inbound: Some((REMOTE.into(), AddressSource::Forwarded))
        })
    );
    let _held = sockets.udp(Family::V4).await.unwrap().unwrap();
    assert_eq!(*wire.bound.lock().unwrap(), [REMOTE.1]);
    sockets.revoke();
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

#[tokio::test]
async fn route_limits_and_address_checks_apply_to_control_too() {
    assert_eq!(payload(Family::V6, 1327), None);
    assert_eq!(payload(Family::V6, 1328), Some(1280));
    assert_eq!(payload(Family::V4, 1360), Some(1332));
    let (sockets, wire) = fixture(1332);
    assert!(sockets.listen().await.unwrap().is_none());
    assert!(sockets.udp(Family::V6).await.unwrap().is_none());
    assert!(fixture(1333).0.udp(Family::V4).await.is_err());
    let udp = sockets.udp(Family::V4).await.unwrap().unwrap().value;
    assert!(sockets.udp(Family::V4).await.is_err());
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
    struct Fixed;
    #[async_trait::async_trait]
    impl InboundListener for Fixed {
        fn local_addr(&self) -> SocketAddr {
            LAN.into()
        }
        async fn accept(&self) -> Result<Dialed, TunnelError> {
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
            Ok(Box::new(Fixed))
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
    let route = |addr| {
        Sockets::new(
            Arc::new(Fixed),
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
    sockets.revoke();
    assert!(dialing.awake() && accepting.awake());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(dial.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
    assert!(matches!(accept.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
}

#[tokio::test]
async fn only_accepted_bounded_files_and_https_sources_are_available() {
    let (sockets, _) = fixture(1332);
    let names = Arc::new(NamesSlot::new(Names::new(DnsChoice::System, None)));
    let source = |kind, location: &str| Source {
        id: SourceId(4),
        kind,
        location: location.to_owned(),
    };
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
    let file = source(
        SourceKind::File,
        concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"),
    );
    let port = sockets.bootstrap(names, vec![file]).unwrap();
    assert_eq!(port.sources(), vec![SourceId(4)]);
    assert!(matches!(
        port.fetch(SourceId(2), 32).await,
        Err(BootstrapError::UnknownSource)
    ));
    assert!(matches!(
        port.fetch(SourceId(4), 1).await,
        Err(BootstrapError::TooLarge)
    ));
    assert_eq!(
        port.fetch(SourceId(4), 512 * 1024)
            .await
            .unwrap()
            .value
            .as_ref(),
        include_bytes!("../../../Cargo.toml")
    );
    sockets.revoke();
    assert!(matches!(
        port.fetch(SourceId(4), 32).await,
        Err(BootstrapError::RouteDown)
    ));
}
