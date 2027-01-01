// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    pipe::{Fallback, HopFailure, Naming},
    test_support::proxy::ProxyServerDouble,
    transport::{TransportKind, TransportProxy},
};
use tokio::{net::UdpSocket, sync::Semaphore};

fn bottom() -> Arc<Egress> {
    Arc::new(crate::test_support::loopback::egress(
        4,
        Duration::from_secs(30),
    ))
}

fn hop(
    kind: TransportKind,
    endpoint: SocketAddr,
    credentials: Option<(&str, &str)>,
    inner: Arc<dyn Dialer>,
) -> Arc<TransportHop> {
    Arc::new(TransportHop::new(
        7,
        TransportProxy {
            kind,
            host: endpoint.ip().to_string(),
            port: endpoint.port(),
            username: credentials.map(|(user, _)| user.into()),
            password: credentials.map(|(_, password)| password.into()),
        },
        inner,
        Duration::from_secs(30),
        Naming::Proxy,
        std::sync::Arc::new(crate::pipe::NamesSlot::new(crate::pipe::Names::new(
            crate::pipe::DnsChoice::System,
            None,
        ))),
        HopFailure::default(),
    ))
}

// A pause the test ends. It records each pause asked for, and lasts until
// the test lets one pass.
struct Held {
    asked: watch::Sender<Vec<Duration>>,
    release: Semaphore,
}

impl Held {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            asked: watch::channel(Vec::new()).0,
            release: Semaphore::new(0),
        })
    }
}

#[async_trait::async_trait]
impl Pause for Held {
    async fn wait(&self, pause: Duration) {
        self.asked.send_modify(|asked| asked.push(pause));
        self.release.acquire().await.unwrap().forget();
    }
}

// A socket through a SOCKS5 hop on the loopback egress to `double`.
async fn open(
    double: &ProxyServerDouble,
    credentials: Option<(&str, &str)>,
    pause: Arc<Held>,
) -> Socks5Socket {
    let hop = hop(TransportKind::Socks5, double.addr, credentials, bottom());
    Socks5Datagrams::pausing(hop, Arc::new(EgressDatagrams(bottom())), pause)
        .open()
        .await
}

async fn peer() -> (UdpSocket, SocketAddr) {
    let socket = crate::test_support::loopback::bind_udp((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = socket.local_addr().unwrap();
    (socket, address)
}

fn is_up(state: &State) -> bool {
    matches!(state, State::Up(_))
}

// A datagram reaches the peer from the relay, and the peer's answer comes
// back unwrapped, from the peer.
async fn round_trip(socket: &Socks5Socket, double: &ProxyServerDouble, peer: &UdpSocket) {
    let address = peer.local_addr().unwrap();
    socket.send_to(b"ping", address).await.unwrap();
    let mut buffer = [0; 64];
    let (len, from) = peer.recv_from(&mut buffer).await.unwrap();
    assert_eq!(&buffer[..len], b"ping");
    assert_eq!(Some(from), double.relay_outbound());
    peer.send_to(b"pong", from).await.unwrap();
    let (len, from) = socket.recv_from(&mut buffer).await.unwrap();
    assert_eq!(&buffer[..len], b"pong");
    assert_eq!(from, address);
}

#[tokio::test]
async fn a_datagram_goes_through_the_relay_and_its_answer_comes_back_unwrapped() {
    let double = ProxyServerDouble::start_udp(None, false).await;
    let socket = open(&double, None, Held::new()).await;
    assert!(is_up(&socket.states().borrow()));
    let (peer, _) = peer().await;
    round_trip(&socket, &double, &peer).await;
}

// A proxy that goes without a word is noticed as libtorrent notices it: the
// control connection from the host is probed after 30 s of silence, then
// every second.
#[tokio::test]
async fn a_control_connection_from_the_host_is_probed_as_libtorrents_is() {
    let double = ProxyServerDouble::start_udp(None, false).await;
    let association = Association {
        hop: hop(TransportKind::Socks5, double.addr, None, bottom()),
        relay: Arc::new(EgressDatagrams(bottom())),
        pause: Held::new(),
    };
    let Ok((dialed, _relayed)) = association.associate().await else {
        panic!("no association");
    };
    let crate::pipe::DialedStream::Socket(control) = &dialed.stream else {
        panic!("the control connection is not a host socket");
    };
    let control = socket2::SockRef::from(control);
    assert!(control.keepalive().unwrap());
    // Windows takes the two times and has no call that reads them back.
    #[cfg(not(windows))]
    {
        assert_eq!(
            control.tcp_keepalive_time().unwrap(),
            Duration::from_secs(30)
        );
        assert_eq!(
            control.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(1)
        );
    }
}

#[tokio::test]
async fn an_association_signs_in_with_the_proxys_credentials() {
    let double = ProxyServerDouble::start_udp(Some(("user".into(), "secret".into())), false).await;
    let socket = open(&double, Some(("user", "secret")), Held::new()).await;
    let (peer, _) = peer().await;
    round_trip(&socket, &double, &peer).await;

    // Rejected credentials are final: no pause, no second try.
    let pause = Held::new();
    let refused = open(&double, Some(("user", "wrong")), pause.clone()).await;
    assert!(matches!(*refused.states().borrow(), State::Refused));
    let error = refused
        .send_to(b"x", peer.local_addr().unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NetworkUnreachable);
    assert!(pause.asked.borrow().is_empty());
    assert_eq!(*double.associations().borrow(), 1);
}

#[tokio::test]
async fn a_relay_named_as_the_unspecified_address_is_the_proxys_own() {
    let double = ProxyServerDouble::start_udp(None, true).await;
    let socket = open(&double, None, Held::new()).await;
    let (peer, _) = peer().await;
    round_trip(&socket, &double, &peer).await;
}

#[tokio::test]
async fn a_proxy_that_refuses_udp_associate_is_not_asked_again() {
    let double = ProxyServerDouble::start(TransportKind::Socks5, None, Default::default()).await;
    let pause = Held::new();
    let socket = open(&double, None, pause.clone()).await;
    assert!(matches!(*socket.states().borrow(), State::Refused));
    assert!(pause.asked.borrow().is_empty());
}

// While the association is down a send fails, and nothing reaches the peer
// by any other path. The next association carries datagrams again.
#[tokio::test]
async fn a_dropped_control_connection_drops_datagrams_until_the_next_association() {
    let double = ProxyServerDouble::start_udp(None, false).await;
    let pause = Held::new();
    let socket = open(&double, None, pause.clone()).await;
    let (peer, address) = peer().await;
    round_trip(&socket, &double, &peer).await;
    let first_relay = double.relay_outbound();

    let mut states = socket.states();
    double.hang_up();
    states
        .wait_for(|state| matches!(state, State::Down))
        .await
        .unwrap();
    let error = socket.send_to(b"lost", address).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NetworkUnreachable);

    // After one association that ended within its first minute, the first
    // pause is five seconds.
    pause
        .asked
        .subscribe()
        .wait_for(|asked| !asked.is_empty())
        .await
        .unwrap();
    assert_eq!(*pause.asked.borrow(), [Duration::from_secs(5)]);
    pause.release.add_permits(1);
    states.wait_for(is_up).await.unwrap();
    assert_eq!(*double.associations().borrow(), 2);

    // The first datagram the peer receives after the hang-up is the one
    // sent once the new association is up, from the new relay.
    socket.send_to(b"after", address).await.unwrap();
    let mut buffer = [0; 64];
    let (len, from) = peer.recv_from(&mut buffer).await.unwrap();
    assert_eq!(&buffer[..len], b"after");
    assert_eq!(Some(from), double.relay_outbound());
    assert_ne!(Some(from), first_relay);
}

#[tokio::test]
async fn a_fragmented_datagram_from_the_relay_is_dropped() {
    let double = ProxyServerDouble::start_udp(None, false).await;
    let socket = open(&double, None, Held::new()).await;
    let (peer, address) = peer().await;
    round_trip(&socket, &double, &peer).await;

    let mut fragment = vec![0, 0, 1, 1, 127, 0, 0, 1];
    fragment.extend_from_slice(&address.port().to_be_bytes());
    fragment.extend_from_slice(b"frag");
    double.inject(&fragment).await;
    let mut whole = vec![0, 0, 0, 1, 127, 0, 0, 1];
    whole.extend_from_slice(&address.port().to_be_bytes());
    whole.extend_from_slice(b"whole");
    double.inject(&whole).await;

    let mut buffer = [0; 64];
    let (len, from) = socket.recv_from(&mut buffer).await.unwrap();
    assert_eq!(&buffer[..len], b"whole");
    assert_eq!(from, address);
}

const RELAY: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080);

// A relay socket the test drives. Its own `closed` never resolves, so the
// association task never learns that it stopped: only its sends and
// receives see it.
#[derive(Default)]
struct Scripted {
    closed: std::sync::atomic::AtomicBool,
    send_error: std::sync::Mutex<Option<io::ErrorKind>>,
    replies: std::sync::Mutex<std::collections::VecDeque<io::Result<Vec<u8>>>>,
    // When each receive was asked for.
    receives: watch::Sender<Vec<tokio::time::Instant>>,
}

#[async_trait::async_trait]
impl DatagramSocket for Scripted {
    async fn send_to(&self, _data: &[u8], _target: SocketAddr) -> io::Result<()> {
        if self.is_closed() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "the tunnel has stopped",
            ));
        }
        match *self.send_error.lock().unwrap() {
            Some(kind) => Err(io::Error::new(kind, "send")),
            None => Ok(()),
        }
    }
    async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.receives
            .send_modify(|receives| receives.push(tokio::time::Instant::now()));
        let reply = self.replies.lock().unwrap().pop_front();
        match reply {
            Some(Ok(packet)) => {
                buffer[..packet.len()].copy_from_slice(&packet);
                Ok((packet.len(), RELAY))
            }
            Some(Err(error)) => Err(error),
            None => std::future::pending().await,
        }
    }
    fn local_addr(&self) -> Option<SocketAddr> {
        None
    }
    fn link_mtu(&self) -> Option<u16> {
        None
    }
    fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::Relaxed)
    }
    async fn closed(&self) {
        std::future::pending().await
    }
}

// A socket whose association is up on `relay`, held by a task that never
// changes its state.
fn riding(relay: Arc<Scripted>) -> Socks5Socket {
    let relayed = Arc::new(Relayed {
        socket: relay,
        relay: RELAY,
    });
    let (states, watching) = watch::channel(State::Up(relayed));
    Socks5Socket {
        states: watching,
        task: tokio::spawn(async move {
            let _states = states;
            std::future::pending().await
        }),
    }
}

// A send in the moment between the relay socket stopping and the
// association task seeing it fails as a send with no association does, not
// with the stopped socket's own error. Any other failure is passed on.
#[tokio::test]
async fn a_send_on_a_stopped_relay_socket_fails_as_the_association_being_down() {
    let relay = Arc::new(Scripted::default());
    let socket = riding(relay.clone());
    let peer: SocketAddr = "192.0.2.1:6881".parse().unwrap();

    *relay.send_error.lock().unwrap() = Some(io::ErrorKind::Other);
    let error = socket.send_to(b"x", peer).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Other);

    relay
        .closed
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let error = socket.send_to(b"x", peer).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NetworkUnreachable);
    assert_eq!(error.to_string(), down().to_string());
    assert!(is_up(&socket.states().borrow()));
}

// A receive the relay socket fails without stopping rests a second before
// the next one, rather than asking again at once.
#[tokio::test(start_paused = true)]
async fn a_failed_receive_on_a_relay_socket_that_has_not_stopped_rests_before_the_next() {
    let relay = Arc::new(Scripted::default());
    let peer: SocketAddr = "192.0.2.1:6881".parse().unwrap();
    relay
        .replies
        .lock()
        .unwrap()
        .extend([Err(io::Error::other("receive")), Ok(wrap(peer, b"after"))]);
    let socket = riding(relay.clone());

    let mut buffer = [0; 64];
    let (len, from) = socket.recv_from(&mut buffer).await.unwrap();
    assert_eq!((&buffer[..len], from), (&b"after"[..], peer));
    let receives = relay.receives.borrow().clone();
    assert_eq!(receives.len(), 2);
    assert_eq!(receives[1] - receives[0], RECEIVE_REST);
}

// A stage whose dials reach an in-memory SOCKS5 proxy that grants each
// association on relay `RELAY`, then hangs it up at once while `at_once`
// holds, or else when the test bumps `hang_up`.
struct Granting {
    at_once: std::sync::atomic::AtomicBool,
    hang_up: watch::Sender<u64>,
    associations: watch::Sender<usize>,
}

impl Granting {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            at_once: std::sync::atomic::AtomicBool::new(true),
            hang_up: watch::channel(0).0,
            associations: watch::channel(0).0,
        })
    }
}

#[async_trait::async_trait]
impl Dialer for Granting {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        None
    }
    async fn dial(&self, _: &Target) -> Result<Dialed, super::super::DialError> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        assert!(super::super::Names::current().is_some());
        let (near, mut far) = tokio::io::duplex(1024);
        let at_once = self.at_once.load(std::sync::atomic::Ordering::Relaxed);
        let mut hang_up = self.hang_up.subscribe();
        let associations = self.associations.clone();
        tokio::spawn(async move {
            let mut greeting = [0; 3];
            far.read_exact(&mut greeting).await.unwrap();
            far.write_all(&[5, 0]).await.unwrap();
            let mut request = [0; 10];
            far.read_exact(&mut request).await.unwrap();
            let mut reply = vec![5, 0, 0, ATYP_IPV4, 127, 0, 0, 1];
            reply.extend_from_slice(&RELAY.port().to_be_bytes());
            far.write_all(&reply).await.unwrap();
            associations.send_modify(|count| *count += 1);
            if !at_once {
                let _ = hang_up.changed().await;
            }
        });
        Ok(Dialed {
            stream: super::super::DialedStream::Tunnel(Box::new(near)),
            outcome: Default::default(),
            path: Default::default(),
            peer: None,
            source: None,
            setup: None,
            read_mark: None,
        })
    }
    fn budget(&self) -> Duration {
        Duration::from_secs(1)
    }
    fn describe(&self) -> String {
        "granting".into()
    }
}

// A relay transport whose sockets are scripted ones.
struct ScriptedRelays;

#[async_trait::async_trait]
impl DatagramTransport for ScriptedRelays {
    async fn resolve(&self, _host: &str) -> Result<Vec<IpAddr>, TunnelError> {
        Ok(Vec::new())
    }
    async fn bind(&self, _peer: SocketAddr) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        Ok(Arc::new(Scripted::default()))
    }
}

#[tokio::test]
async fn cancelling_an_unanswered_association_drops_the_control_dial() {
    struct Unanswered {
        started: tokio::sync::Notify,
        active: Semaphore,
    }
    #[async_trait::async_trait]
    impl Dialer for Unanswered {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, super::super::DialError> {
            let _active = self.active.acquire().await.unwrap();
            self.started.notify_one();
            std::future::pending().await
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "unanswered".into()
        }
    }
    let proxy = Arc::new(Unanswered {
        started: Default::default(),
        active: Semaphore::new(1),
    });
    let hop = hop(TransportKind::Socks5, RELAY, None, proxy.clone());
    let transport = Socks5Datagrams::new(hop, Arc::new(ScriptedRelays));
    tokio::select! {
        _ = transport.open() => panic!("unanswered association opened"),
        () = proxy.started.notified() => {}
    }
    drop(proxy.active.acquire().await.unwrap());
}

// An association that ends soon after it came up is a failure: a proxy
// that grants and hangs up at once is asked again after growing pauses. One
// that held a minute starts the count again.
#[tokio::test(start_paused = true)]
async fn an_association_that_ends_at_once_counts_as_a_failure() {
    let proxy = Granting::new();
    let pause = Held::new();
    let endpoint: SocketAddr = "192.0.2.1:1080".parse().unwrap();
    let hop = hop(TransportKind::Socks5, endpoint, None, proxy.clone());
    let socket = Socks5Datagrams::pausing(hop, Arc::new(ScriptedRelays), pause.clone())
        .open()
        .await;
    let mut asked = pause.asked.subscribe();
    let mut associations = proxy.associations.subscribe();

    for count in 1..=3 {
        asked.wait_for(|asked| asked.len() == count).await.unwrap();
        pause.release.add_permits(1);
    }
    asked.wait_for(|asked| asked.len() == 4).await.unwrap();
    assert_eq!(
        *asked.borrow(),
        [5, 7, 9, 13].map(Duration::from_secs),
        "pauses after 1, 2, 3 and 4 failures in a row"
    );

    // The next association holds a minute, then ends.
    proxy
        .at_once
        .store(false, std::sync::atomic::Ordering::Relaxed);
    pause.release.add_permits(1);
    associations.wait_for(|count| *count == 5).await.unwrap();
    let mut states = socket.states();
    states.wait_for(is_up).await.unwrap();
    tokio::time::advance(HELD).await;
    proxy.hang_up.send_modify(|generation| *generation += 1);
    asked.wait_for(|asked| asked.len() == 5).await.unwrap();
    assert_eq!(asked.borrow()[4], pause_after(0));
}

#[test]
fn the_pause_grows_with_failures_in_a_row() {
    assert_eq!(pause_after(0), Duration::from_secs(5));
    assert_eq!(pause_after(1), Duration::from_secs(5));
    assert_eq!(pause_after(4), Duration::from_secs(13));
    assert_eq!(pause_after(16), Duration::from_secs(125));
    assert_eq!(pause_after(u32::MAX), Duration::from_secs(125));
}

#[test]
fn the_udp_header_wraps_and_unwraps_both_families() {
    for target in ["192.0.2.1:6881", "[2001:db8::1]:6881"] {
        let target: SocketAddr = target.parse().unwrap();
        let packet = wrap(target, b"data");
        let (start, from) = unwrap(&packet).unwrap();
        assert_eq!((&packet[start..], from), (&b"data"[..], target));
    }
    assert_eq!(wrap("192.0.2.1:1".parse().unwrap(), b"").len(), 10);
    assert_eq!(wrap("[2001:db8::1]:1".parse().unwrap(), b"").len(), 22);

    // A sender named by its address in text.
    let mut named = vec![0, 0, 0, ATYP_DOMAIN, 9];
    named.extend_from_slice(b"192.0.2.1");
    named.extend_from_slice(&[0, 80]);
    named.extend_from_slice(b"x");
    assert_eq!(
        unwrap(&named),
        Some((named.len() - 1, "192.0.2.1:80".parse().unwrap()))
    );
    // Nothing to deliver: a bare header, a fragment, a host name, a cut
    // address.
    assert_eq!(unwrap(&wrap("192.0.2.1:1".parse().unwrap(), b"")), None);
    let mut fragment = wrap("192.0.2.1:1".parse().unwrap(), b"x");
    fragment[2] = 1;
    assert_eq!(unwrap(&fragment), None);
    let mut host = vec![0, 0, 0, ATYP_DOMAIN, 4];
    host.extend_from_slice(b"host\0\x50x");
    assert_eq!(unwrap(&host), None);
    assert_eq!(unwrap(&[0, 0, 0, ATYP_IPV6, 1, 2, 3]), None);
}

// A SOCKS5 hop carries datagrams only where they go through every stage
// beneath it; an HTTP CONNECT hop carries none.
#[test]
fn a_socks5_hop_carries_datagrams_only_over_a_stage_that_carries_them() {
    let endpoint: SocketAddr = "192.0.2.1:1080".parse().unwrap();
    let socks = |inner: Arc<dyn Dialer>| -> Arc<dyn Dialer> {
        hop(TransportKind::Socks5, endpoint, None, inner)
    };
    let connect = |inner: Arc<dyn Dialer>| -> Arc<dyn Dialer> {
        hop(TransportKind::HttpConnect, endpoint, None, inner)
    };

    // On the egress, and on another SOCKS5 hop.
    assert!(socks(bottom()).datagrams().is_some());
    assert!(socks(socks(bottom())).datagrams().is_some());
    // HTTP CONNECT, on the egress or beneath SOCKS5.
    assert!(connect(bottom()).datagrams().is_none());
    assert!(socks(connect(bottom())).datagrams().is_none());
    assert!(connect(socks(bottom())).datagrams().is_none());
    // The egress itself carries a session's datagrams no more than before.
    assert!(bottom().datagrams().is_none());

    // A ladder carries the datagrams of the rung a dial would try.
    let ladder = Arc::new(Fallback::new(vec![socks(bottom()), connect(bottom())]));
    assert!(Arc::clone(&ladder).datagrams().is_some());
    ladder.report_rung(
        0,
        Some(&crate::pipe::DialError::Egress(io::Error::other("down"))),
    );
    assert!(ladder.datagrams().is_none());
}
