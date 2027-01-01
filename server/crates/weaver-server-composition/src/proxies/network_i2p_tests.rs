// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::rss::RssPersistenceQueries;
use weaver_tunnel::{
    i2p::{
        I2pSessionOptions, I2pTunnelProvider, SamBridge,
        fixture::{SamBridgeDouble, SamListening},
    },
    pipe::{Inbound, PeerIdentity},
    resolution::record::Recording,
    test_support::proxy::ProxyServerDouble,
};

const I2P: u32 = 5;
const SOCKS: u32 = 1;
const LISTED_DNS: u32 = 3;
const SCOPE: TorrentScope = TorrentScope::Category(1);
const WAIT: Duration = Duration::from_secs(300);
// Whether a kernel socket here takes a read mark.
const MARKS: bool = cfg!(any(
    target_vendor = "apple",
    target_os = "linux",
    target_os = "freebsd"
));

fn i2p_at(port: u16) -> ProxyProfile {
    ProxyProfile {
        id: I2P,
        name: "i2p".into(),
        kind: ProxyKind::I2p,
        host: "127.0.0.1".into(),
        port,
        // Hop timeouts are not under test here.
        timeout_seconds: 300,
        ..proxy()
    }
}

// A torrent route on the System egress through `rung` alone, naming with
// listed servers asked from the egress.
fn torrent_route(rung: Rung) -> RoutingPolicy {
    RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![rung],
                direct_fallback: false,
            },
        }],
        dns_profile_id: Some(LISTED_DNS),
        ..Default::default()
    }
}

// DNS profile `LISTED_DNS`: Weaver asks the server at `server` from the
// egress.
fn listed_dns(server: std::net::SocketAddr) -> crate::proxies::StoredDns {
    use crate::proxies::{
        DnsProfile, DnsProfileKind, DnsServerList, DnsTransit, DnsTrust, DnsWho, ListedServer,
        ListedWire, StoredDns,
    };
    StoredDns {
        lists: HashMap::from([(
            LISTED_DNS,
            DnsServerList {
                id: LISTED_DNS,
                name: "Listed".into(),
                servers: vec![ListedServer {
                    address: server,
                    wire: ListedWire::Plain,
                }],
            },
        )]),
        profiles: HashMap::from([(
            LISTED_DNS,
            DnsProfile {
                kind: DnsProfileKind::Route,
                id: LISTED_DNS,
                name: "Listed".into(),
                who: DnsWho::Weaver,
                transit: Some(DnsTransit::Egress),
                trust: DnsTrust::AsSent,
                server_list_id: Some(LISTED_DNS),
                system_fallback: false,
            },
        )]),
        ..Default::default()
    }
}

struct Fixture {
    runtime: Arc<NetworkRuntime>,
    bridge: SamBridgeDouble,
    listening: SamListening,
    // The listed DNS server the route names with: a socket nothing
    // answers on, where a query would wait.
    dns: std::net::UdpSocket,
}

// A runtime whose torrent route runs through `rung` to the I2P proxy, the
// bridge double on a loopback port and a DNS server double the route names
// with. `profiles` adds the proxies beneath.
async fn fixture(rung: Rung, profiles: Vec<ProxyProfile>) -> Fixture {
    let bridge = SamBridgeDouble::new();
    let listening = bridge.listen().await;
    let dns = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    dns.set_nonblocking(true).unwrap();
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.dns = Arc::new(listed_dns(dns.local_addr().unwrap()));
    for profile in profiles.into_iter().chain([i2p_at(listening.addr.port())]) {
        config.profiles.insert(profile.id, profile);
    }
    let torrent = Consumer::Torrent(SCOPE);
    config.consumers.insert(torrent.key());
    config.policies.insert(torrent.key(), torrent_route(rung));
    runtime.apply_configuration(config).unwrap();
    Fixture {
        runtime,
        bridge,
        listening,
        dns,
    }
}

// Whether nothing was asked of the listed server. A dial that asked it
// would have waited on its answer, so a query sent is there by now.
fn nothing_asked(dns: &std::net::UdpSocket) -> bool {
    matches!(
        dns.recv(&mut [0; 512]),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
    )
}

fn target(host: &str) -> Target {
    Target {
        host: host.into(),
        port: 80,
        purpose: Purpose::Probe,
        addresses: Vec::new(),
    }
}

fn commands_like(bridge: &SamBridgeDouble, prefix: &str) -> Vec<String> {
    bridge.state(|state| {
        state
            .commands()
            .iter()
            .filter(|line| line.starts_with(prefix))
            .cloned()
            .collect()
    })
}

// A destination on the bridge, listening, at `name`.
async fn peer_at(
    bridge: &SamBridgeDouble,
    name: &str,
) -> (
    I2pTunnelProvider,
    Box<dyn weaver_tunnel::pipe::InboundListener>,
) {
    let peer = I2pTunnelProvider::new(
        SamBridge {
            host: "bridge.invalid".into(),
            port: 7656,
        },
        I2pSessionOptions::default(),
        bridge.transport(),
    );
    weaver_tunnel::TunnelProvider::prepare(&peer).await.unwrap();
    let destination = peer.local_destination().unwrap();
    bridge.add_name(name, destination.clone());
    let listening = peer.listen(0, false).await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(destination.hash()) == 1)
        .await;
    (peer, listening)
}

// A torrent route over I2P comes up, and a name reaches the router as a
// STREAM CONNECT: no lookup at the bridge, none at the route's servers,
// none at this machine's.
#[tokio::test]
async fn a_torrent_route_over_i2p_hands_the_router_its_names() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(leg.i2p().is_some());
    let (peer, listening) = peer_at(&fixture.bridge, "site.i2p").await;

    let recording = Arc::new(Recording::default());
    let dialed = recording
        .scope(leg.dialer().dial(&target("site.i2p")))
        .await
        .unwrap();
    let accepted = listening.accept().await.unwrap();
    let resolution = recording.finish("site.i2p", 80, None).unwrap();
    assert_eq!(resolution.by, ResolvedBy::Proxy);
    assert_eq!(resolution.proxy, Some(I2P));
    assert!(resolution.servers.is_empty());
    assert!(resolution.addresses.is_empty());
    assert_eq!(resolution.connected, None);

    let connects = commands_like(&fixture.bridge, "STREAM CONNECT");
    assert_eq!(connects.len(), 1);
    assert!(connects[0].contains("DESTINATION=site.i2p"), "{connects:?}");
    assert!(commands_like(&fixture.bridge, "NAMING LOOKUP NAME=site").is_empty());
    assert!(nothing_asked(&fixture.dns));
    drop((dialed, accepted));
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    fixture.runtime.shutdown().await;
}

// An address, a pinned address and a name outside I2P are refused before
// anything reaches the bridge or a resolver.
#[tokio::test]
async fn an_address_or_a_name_outside_i2p_is_refused_with_nothing_sent() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let dialer = leg.dialer();
    let pinned = Target {
        addresses: vec!["192.0.2.1".parse().unwrap()],
        ..target("site.i2p")
    };
    for refused in [
        target("192.0.2.1"),
        target("2001:db8::1"),
        target("example.com"),
        pinned,
    ] {
        let Err(error) = dialer.dial(&refused).await else {
            panic!("{} was dialled", refused.host);
        };
        assert!(matches!(&error, DialError::NotAnI2pName { .. }), "{error}");
    }
    // A lookup is refused alike.
    assert!(dialer.resolve("example.com").await.is_err());
    fixture.bridge.state(|state| {
        assert!(state.connects().is_empty());
        assert!(state.commands().is_empty());
    });
    assert!(nothing_asked(&fixture.dns));
    fixture.runtime.shutdown().await;
}

// The consumers besides torrents whose requests may end at an I2P proxy.
const FETCHING: [Consumer; 2] = [Consumer::CrossSeedSearch, Consumer::Rss(FEED)];
const FEED: u32 = 1;

// A runtime whose route for `consumer` runs through the I2P proxy at the
// bridge double, naming with a server double asked from the egress.
async fn over_i2p(
    consumer: Consumer,
) -> (
    Arc<crate::proxies::ProxyRuntime>,
    SamBridgeDouble,
    SamListening,
    std::net::UdpSocket,
) {
    let bridge = SamBridgeDouble::new();
    let listening = bridge.listen().await;
    let dns = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    dns.set_nonblocking(true).unwrap();
    let mut listed = listed_dns(dns.local_addr().unwrap());
    let db = Database::open_in_memory().unwrap();
    let mut list = listed.lists.remove(&LISTED_DNS).unwrap();
    list.id = 0;
    let mut profile = listed.profiles.remove(&LISTED_DNS).unwrap();
    profile.id = 0;
    profile.server_list_id = Some(db.save_dns_server_list(list, true).unwrap().id);
    let profile = db.save_dns_profile(profile, true).unwrap();
    db.save_proxy_profile(&i2p_at(listening.addr.port()))
        .unwrap();
    db.insert_rss_feed(&feed()).unwrap();
    db.save_proxy_routing_policy(
        consumer,
        &RoutingPolicy {
            dns_profile_id: Some(profile.id),
            ..torrent_route(Rung::Proxy { id: I2P })
        },
    )
    .unwrap();
    let runtime = crate::proxies::ProxyRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    (runtime, bridge, listening, dns)
}

// The feed a feed's route belongs to.
fn feed() -> crate::rss::RssFeedRow {
    crate::rss::RssFeedRow {
        id: FEED,
        name: "On I2P".into(),
        url: "http://site.i2p/feed".into(),
        enabled: true,
        poll_interval_secs: 900,
        username: None,
        password: None,
        default_category: None,
        default_metadata: Vec::new(),
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
        scripts: Vec::new(),
    }
}

// Reads one HTTP request off the next stream to reach `listening` and
// answers it with `answer`.
async fn answered_once(
    listening: Box<dyn weaver_tunnel::pipe::InboundListener>,
    answer: &'static str,
) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = listening.accept().await.unwrap().stream.into_tunnel();
    let mut asked = Vec::new();
    let whole = loop {
        let mut piece = [0; 1024];
        let read = stream.read(&mut piece).await.unwrap();
        assert_ne!(read, 0, "the request was cut short");
        asked.extend_from_slice(&piece[..read]);
        let text = String::from_utf8(asked.clone()).unwrap();
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let length = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, length)| length.trim().parse().unwrap());
        if body.len() == length {
            break text;
        }
    };
    stream.write_all(answer.as_bytes()).await.unwrap();
    stream.shutdown().await.unwrap();
    whole
}

fn fetching() -> crate::proxies::FetchOptions {
    crate::proxies::FetchOptions {
        label: "TEST",
        timeout: WAIT,
        redirects: 3,
        user_agent: "weaver-test",
        https_only: false,
        allow_private_network: false,
    }
}

const ANSWERED: &str = "HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\nfetched";
const SENT_OFF_I2P: &str = "HTTP/1.1 302 Found\r\nLocation: http://clearnet.test/feed\r\n\
     Content-Length: 0\r\nConnection: close\r\n\r\n";

// A search or a feed's request is carried to an I2P host by the I2P leg, its
// body with it, and the name goes to the router alone.
#[tokio::test]
async fn a_request_on_an_i2p_route_is_fetched_through_it() {
    for consumer in FETCHING {
        fetched_through_i2p(consumer).await;
    }
}

async fn fetched_through_i2p(consumer: Consumer) {
    let (runtime, bridge, _listening, dns) = over_i2p(consumer).await;
    let (peer, listening) = peer_at(&bridge, "site.i2p").await;
    let url = "http://site.i2p/search".parse().unwrap();
    let first = crate::proxies::FirstRequest {
        method: http::Method::POST,
        headers: http::HeaderMap::new(),
        body: Some("a body".into()),
    };
    let options = fetching();
    let (response, asked) = tokio::join!(
        crate::proxies::routed_request(&runtime, consumer, &url, &options, &first),
        answered_once(listening, ANSWERED),
    );
    assert_eq!(response.unwrap().text().await.unwrap(), "fetched");
    assert!(asked.starts_with("POST /search HTTP/1.1\r\n"), "{asked}");
    assert!(asked.ends_with("\r\n\r\na body"), "{asked}");

    let connects = commands_like(&bridge, "STREAM CONNECT");
    assert_eq!(connects.len(), 1);
    assert!(connects[0].contains("DESTINATION=site.i2p"), "{connects:?}");
    assert!(nothing_asked(&dns));
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    runtime.stop_all().await;
}

// An I2P route fetches only http from I2P hosts: https and any other host
// are refused with the bridge and the route's servers never asked.
#[tokio::test]
async fn an_i2p_route_reaches_only_i2p_over_http() {
    for consumer in FETCHING {
        only_i2p_over_http(consumer).await;
    }
}

async fn only_i2p_over_http(consumer: Consumer) {
    use crate::proxies::{FetchFailureKind, routed_fetch, routed_send};
    let (runtime, bridge, _listening, dns) = over_i2p(consumer).await;
    for (url, kind) in [
        ("https://site.i2p/search", FetchFailureKind::HttpsOnI2p),
        ("http://clearnet.test/", FetchFailureKind::OtherHostOnI2p),
        ("https://clearnet.test/", FetchFailureKind::OtherHostOnI2p),
        ("http://192.0.2.1/", FetchFailureKind::OtherHostOnI2p),
    ] {
        let url: reqwest::Url = url.parse().unwrap();
        let failure = routed_fetch(&runtime, consumer, &url, &fetching(), |request, _, _| {
            request
        })
        .await
        .unwrap_err();
        assert_eq!(failure.kind, kind, "{url}: {failure:?}");
        assert!(!failure.asked, "{url}: {failure:?}");
        let sent = crate::proxies::RoutedRequest {
            label: "TEST",
            method: http::Method::POST,
            url: url.clone(),
            headers: http::HeaderMap::new(),
            body: "a body".into(),
            timeout: WAIT,
            user_agent: "weaver-test",
        };
        let failure = routed_send(&runtime, consumer, &sent).await.err().unwrap();
        assert_eq!(failure.kind, kind, "sent to {url}: {failure:?}");
    }
    bridge.state(|state| assert!(state.connects().is_empty()));
    assert!(commands_like(&bridge, "STREAM CONNECT").is_empty());
    assert!(nothing_asked(&dns));
    runtime.stop_all().await;
}

// An I2P host that sends the fetch off I2P ends it there: nothing is asked
// of the other host, or for its name.
#[tokio::test]
async fn a_redirect_off_i2p_is_refused_on_its_hop() {
    for consumer in FETCHING {
        redirect_off_i2p(consumer).await;
    }
}

async fn redirect_off_i2p(consumer: Consumer) {
    let (runtime, bridge, _listening, dns) = over_i2p(consumer).await;
    let (peer, listening) = peer_at(&bridge, "site.i2p").await;
    let url = "http://site.i2p/feed".parse().unwrap();
    let options = fetching();
    let (failure, asked) = tokio::join!(
        crate::proxies::routed_fetch(&runtime, consumer, &url, &options, |request, _, _| request,),
        answered_once(listening, SENT_OFF_I2P),
    );
    let failure = failure.unwrap_err();
    assert_eq!(
        failure.kind,
        crate::proxies::FetchFailureKind::OtherHostOnI2p,
        "{failure:?}"
    );
    assert!(failure.asked);
    assert!(asked.starts_with("GET /feed HTTP/1.1\r\n"), "{asked}");
    assert_eq!(commands_like(&bridge, "STREAM CONNECT").len(), 1);
    assert!(nothing_asked(&dns));
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    runtime.stop_all().await;
}

// An address goes with a route only when both are I2P's, over http.
#[test]
fn an_address_and_a_route_go_together_or_are_told_apart() {
    use crate::proxies::{I2pAddressFault, i2p_address_fault};
    for (url, on_i2p, fault) in [
        ("http://site.i2p/feed", true, None),
        ("https://clearnet.test/feed", false, None),
        ("http://clearnet.test/feed", false, None),
        (
            "http://site.i2p/feed",
            false,
            Some(I2pAddressFault::HostOffI2p),
        ),
        (
            "http://clearnet.test/feed",
            true,
            Some(I2pAddressFault::OtherHostOnI2p),
        ),
        (
            "http://192.0.2.1/feed",
            true,
            Some(I2pAddressFault::OtherHostOnI2p),
        ),
        (
            "https://site.i2p/feed",
            true,
            Some(I2pAddressFault::HttpsOnI2p),
        ),
    ] {
        assert_eq!(
            i2p_address_fault(&url.parse().unwrap(), on_i2p),
            fault,
            "{url} {on_i2p}"
        );
    }
}

// With its bridge out of reach the route fails closed, and the leg says
// the bridge could not be reached.
#[tokio::test]
async fn a_route_whose_bridge_is_down_fails_closed_and_says_so() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let Fixture {
        runtime,
        bridge,
        listening,
        dns,
    } = fixture;
    listening.close().await;
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let Err(error) = leg.dialer().dial(&target("site.i2p")).await else {
        panic!("a route whose bridge is down dialled");
    };
    assert_eq!(
        error.fault(WAIT),
        ProxyFault::I2pBridgeUnreachable,
        "{error}"
    );
    let failing = leg.stage.failing_hop().unwrap();
    assert_eq!(failing.proxy, I2P);
    assert_eq!(failing.fault, ProxyFault::I2pBridgeUnreachable);
    assert!(bridge.state(|state| state.commands().is_empty()));
    assert!(nothing_asked(&dns));
    runtime.shutdown().await;
}

// A SOCKS proxy beneath carries the leg to the bridge: the bridge is
// reached only through it.
#[tokio::test]
async fn a_socks_proxy_beneath_carries_the_leg_to_its_bridge() {
    let bridge = SamBridgeDouble::new();
    let listening = bridge.listen().await;
    let socks = ProxyServerDouble::start(
        weaver_tunnel::transport::TransportKind::Socks5,
        None,
        HashMap::from([(
            ("127.0.0.1".to_owned(), listening.addr.port()),
            listening.addr,
        )]),
    )
    .await;
    // The fixture's own bridge is not used: the I2P proxy names the one the
    // SOCKS double carries to.
    let fixture = fixture(
        Rung::Chain {
            ids: vec![SOCKS, I2P],
        },
        vec![ProxyProfile {
            id: SOCKS,
            name: "socks".into(),
            host: "127.0.0.1".into(),
            port: socks.addr.port(),
            timeout_seconds: 300,
            ..proxy()
        }],
    )
    .await;
    let mut config = fixture.runtime.configuration.read().unwrap().clone();
    config.profiles.insert(
        I2P,
        ProxyProfile {
            revision: 2,
            ..i2p_at(listening.addr.port())
        },
    );
    fixture.runtime.apply_configuration(config).unwrap();

    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let (peer, accepting) = peer_at(&bridge, "site.i2p").await;
    let dialed = leg.dialer().dial(&target("site.i2p")).await.unwrap();
    let accepted = accepting.accept().await.unwrap();
    assert!(
        socks
            .targets
            .lock()
            .unwrap()
            .iter()
            .all(|(host, port)| host == "127.0.0.1" && *port == listening.addr.port())
    );
    assert!(!socks.targets.lock().unwrap().is_empty());
    assert_eq!(commands_like(&bridge, "STREAM CONNECT").len(), 1);
    assert!(fixture.bridge.state(|state| state.connects().is_empty()));
    // Past the SOCKS proxy's reply, the socket carries the bridge's bytes
    // as they came, so the stream carries its read mark.
    assert_eq!(dialed.read_mark.is_some(), MARKS);
    drop((dialed, accepted));
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    fixture.runtime.shutdown().await;
}

// A WireGuard tunnel beneath carries the leg's handle to its bridge as it
// is: a stream the handle opens reaches the bridge only inside the
// tunnel, and nothing on the way resolves a name, at the tunnel, the
// route's servers or this machine's.
#[tokio::test]
async fn a_wireguard_tunnel_beneath_carries_the_legs_handle_to_its_bridge() {
    use weaver_tunnel::test_support::{
        TEST_PEER_ADDRESS, WireGuardTestPeer, WireGuardTestPeerOptions,
    };
    const WG: u32 = 2;
    let bridge = SamBridgeDouble::new();
    let listening = bridge.listen().await;
    // The tunnel's peer carries what reaches its port inside the tunnel to
    // the bridge.
    let tunnel = WireGuardTestPeer::start_for_downloads(
        WireGuardTestPeerOptions::default(),
        Some(listening.addr),
        Duration::ZERO,
        false,
    )
    .await;
    let fixture = fixture(
        Rung::Chain { ids: vec![WG, I2P] },
        vec![wireguard_profile(
            WG,
            &tunnel,
            "127.0.0.1".into(),
            tunnel.endpoint().port(),
        )],
    )
    .await;
    let mut config = fixture.runtime.configuration.read().unwrap().clone();
    config.profiles.insert(
        I2P,
        ProxyProfile {
            revision: 2,
            host: TEST_PEER_ADDRESS.to_string(),
            port: tunnel.http_port(),
            ..i2p_at(0)
        },
    );
    fixture.runtime.apply_configuration(config).unwrap();

    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    let (peer, accepting) = peer_at(&bridge, "site.i2p").await;
    let destination = peer.local_destination().unwrap();
    let opened = handle
        .open(
            weaver_tunnel::i2p::Peer::Hash(destination.hash()),
            0,
            weaver_tunnel::i2p::session::Caller::SHARED,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
    let _accepted = accepting.accept().await.unwrap();

    assert_eq!(opened.path.proxies, [WG, I2P]);
    let connects = commands_like(&bridge, "STREAM CONNECT");
    assert_eq!(connects.len(), 1, "{connects:?}");
    assert!(connects[0].contains(&format!(
        "DESTINATION={}",
        weaver_tunnel::i2p::B32Host::b32_host(&destination.hash())
    )));
    // The bridge was reached inside the tunnel, never past it: the
    // fixture's own bridge saw nothing, and the tunnel's peer carried no
    // request of its own.
    assert!(fixture.bridge.state(|state| state.connects().is_empty()));
    assert!(tunnel.requests().is_empty());
    assert!(tunnel.dns_queries().is_empty());
    assert!(
        commands_like(&bridge, "NAMING LOOKUP")
            .iter()
            .all(|line| line.contains("NAME=ME")),
    );
    assert!(nothing_asked(&fixture.dns));
    drop(opened);
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    fixture.runtime.shutdown().await;
}

// An I2P leg carries no datagrams: none are offered, and its listener
// binds none. It listens at its session's destination.
#[tokio::test]
async fn an_i2p_leg_carries_no_datagrams_and_listens_at_its_destination() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let dialer = leg.dialer();
    assert!(Arc::clone(&dialer).datagrams().is_none());
    assert!(Arc::clone(&dialer).carrier_datagrams().is_none());
    let inbound = Arc::clone(&dialer).inbound().unwrap();
    assert!(inbound.bind_datagrams(6881).await.is_err());
    let _listener = inbound.listen(6881, false).await.unwrap();
    fixture
        .bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .any(|line| line.starts_with("STREAM ACCEPT"))
        })
        .await;
    assert_eq!(commands_like(&fixture.bridge, "SESSION CREATE").len(), 1);
    fixture.runtime.shutdown().await;
}

// A test of an I2P proxy brings its session up and reaches nothing past
// the bridge; a test whose bridge is down says so.
#[tokio::test]
async fn a_test_of_an_i2p_proxy_brings_its_session_up() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let route = Route {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Direct,
        }],
        failover: Failover::default(),
    };
    let tests = fixture
        .runtime
        .test_via(&route, SYSTEM_DNS_PROFILE_ID, TestSubject::Proxy(I2P), None)
        .await
        .unwrap();
    assert_eq!(tests.len(), 1);
    assert_eq!(tests[0].outcome, Ok(ProxyTestPass::Connected));
    assert_eq!(commands_like(&fixture.bridge, "SESSION CREATE").len(), 1);
    assert!(commands_like(&fixture.bridge, "STREAM").is_empty());

    let Fixture {
        runtime, listening, ..
    } = fixture;
    listening.close().await;
    let mut config = runtime.configuration.read().unwrap().clone();
    let profile = config.profiles.get_mut(&I2P).unwrap();
    profile.revision += 1;
    runtime.apply_configuration(config).unwrap();
    let tests = runtime
        .test_via(&route, SYSTEM_DNS_PROFILE_ID, TestSubject::Proxy(I2P), None)
        .await
        .unwrap();
    assert_eq!(tests[0].outcome, Err(ProxyFault::I2pBridgeUnreachable));
    assert_eq!(tests[0].failing_proxy, Some(I2P));
    runtime.shutdown().await;
}

// System is asked for a reseed host once it is confirmed, and nothing is
// looked up or dialled before.
#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn a_router_confirmed_on_system_dns_asks_the_host_for_its_reseed_names() {
    use crate::settings::repository::SettingsRepositoryQueries;
    use i2p_fixture::{IssueReason, SourceId, UnixSeconds};
    use weaver_server_db::persistence::encryption::EncryptionKey;
    use weaver_server_db::persistence::i2p::{
        Bootstrap, Reachability, Settings, Signer, Source, SourceKind,
    };

    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let proxies =
        crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let runtime = &proxies.network;
    let store = runtime.i2p_store().unwrap();
    without_built_in_list(runtime).await;
    let bootstrap = Bootstrap {
        sources: vec![Source {
            id: SourceId(0),
            kind: SourceKind::Https,
            location: "https://localhost/".into(),
            operator: None,
        }],
        signers: vec![Signer {
            name: "fixture".into(),
            modulus: [129; 512],
            added_at: UnixSeconds(1),
        }],
    };
    store
        .replace_own_list(&bootstrap, Vec::new(), None)
        .await
        .unwrap();
    let settings = Settings {
        reachability: Reachability::Firewalled,
        ..Default::default()
    };
    store.save_settings(&settings).await.unwrap();

    let mut profile = i2p_at(0);
    profile.host.clear();
    profile.i2p_mode = I2pMode::BuiltIn;
    assert!(db.save_proxy_profile(&profile).is_err());
    proxies.reload().await.unwrap();
    assert!(runtime.i2p_route_key().is_err());
    assert_eq!(runtime.i2p_diagnostics().0, i2p_fixture::State::Off);

    let confirmed = crate::proxies::I2pFirstEnable {
        egress_id: SYSTEM_EGRESS_ID,
        proxy_ids: vec![],
        dns_profile_id: SYSTEM_DNS_PROFILE_ID,
    };
    db.save_first_i2p_router(&profile, &confirmed).unwrap();
    proxies.reload().await.unwrap();
    let rule = db.list_tracker_rules().unwrap().remove(0).id;
    let leg = runtime
        .torrent_leg(TorrentScope::TrackerRule(rule), 0, 1, WAIT)
        .unwrap();
    let handle = leg.i2p().unwrap();
    // Only the host's own resolver answers this name, with an address of this
    // machine, which is refused before anything is dialled.
    let answered = async {
        while !runtime
            .i2p_events()
            .iter()
            .any(|(_, events)| events.reseed_failures(IssueReason::AddressRefused) > 0)
        {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        () = answered => {}
        _ = handle.listen() => panic!("the router ended before its reseed name was answered"),
    }
    let names = runtime.route_names.lock().unwrap().slots
        [&("i2p-bootstrap".to_owned(), SYSTEM_EGRESS_ID)]
        .clone();
    assert_eq!(
        names.get().unwrap().choice(),
        &weaver_tunnel::pipe::DnsChoice::System
    );
    proxies.stop_all().await;
}

// TCP-only, with no router records. No proxy association or DNS is needed.
#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
async fn local_router() -> (Database, Arc<NetworkRuntime>) {
    use weaver_server_db::persistence::encryption::EncryptionKey;

    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let runtime = NetworkRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    let mut profile = i2p_at(0);
    profile.host.clear();
    profile.i2p_mode = I2pMode::BuiltIn;
    config.profiles.insert(I2P, profile);
    config.profiles.insert(
        SOCKS,
        ProxyProfile {
            kind: ProxyKind::HttpConnect,
            host: "127.0.0.1".into(),
            ..proxy()
        },
    );
    let consumer = Consumer::Torrent(SCOPE).key();
    config.consumers.insert(consumer.clone());
    let mut policy = torrent_route(Rung::Chain {
        ids: vec![SOCKS, I2P],
    });
    policy.dns_profile_id = Some(SYSTEM_DNS_PROFILE_ID);
    config.policies.insert(consumer, policy);
    config
        .egresses
        .get_mut(&SYSTEM_EGRESS_ID)
        .unwrap()
        .download_bps = Some(1024);
    runtime.apply_configuration(config).unwrap();
    without_built_in_list(&runtime).await;
    (db, runtime)
}

// A router with the built-in list would ask its real hosts.
async fn without_built_in_list(runtime: &NetworkRuntime) {
    use weaver_server_db::persistence::i2p::ListSettings;
    let settings = ListSettings {
        built_in_disabled: true,
        ..Default::default()
    };
    let store = runtime.i2p_store().unwrap();
    store.save_list_settings(settings).await.unwrap();
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_dns_cutover_keeps_session_generation_and_identity() {
    use i2p_fixture::RouterStore;
    use weaver_server_db::persistence::i2p::Settings;

    let (_db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    let settings = Settings {
        inherit_inbound: false,
        ..Default::default()
    };
    store.save_settings(&settings).await.unwrap();
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    // The router starts, but cannot build tunnels without accepted sources.
    assert!(handle.listen().await.is_err());
    let caps = runtime.i2p_capabilities();
    let before = caps.borrow().clone();
    let identity = store.load_identity().await.unwrap().unwrap();
    let slot = runtime.route_names.lock().unwrap().slots
        [&("i2p-bootstrap".to_owned(), SYSTEM_EGRESS_ID)]
        .clone();
    let mut next = runtime.configuration.read().unwrap().clone();
    let mut dns = listed_dns("192.0.2.53:53".parse().unwrap());
    dns.profiles.get_mut(&LISTED_DNS).unwrap().kind = crate::proxies::DnsProfileKind::ProxyName;
    let choice = dns.choice(LISTED_DNS).unwrap();
    assert_ne!(slot.get().unwrap().choice(), &choice);
    next.dns = Arc::new(dns);
    next.profiles.get_mut(&I2P).unwrap().dns_profile_id = LISTED_DNS;
    runtime.apply_configuration(next).unwrap();
    assert_eq!(slot.get().unwrap().choice(), &choice);
    let selected = Settings {
        dns_profile_id: Some(i64::from(LISTED_DNS)),
        ..settings
    };
    runtime.validate_i2p_settings(&selected).unwrap();
    store.save_settings(&selected).await.unwrap();
    assert!(runtime.apply_i2p_limits(settings, selected).await);
    let retained = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(
        handle
            .session_state()
            .same_channel(&retained.i2p().unwrap().session_state())
    );
    assert_eq!(*caps.borrow(), before);
    assert_eq!(runtime.i2p_route_key().unwrap(), identity.route);
    assert_eq!(store.load_identity().await.unwrap().unwrap(), identity);
    // A router DNS profile other than the built-in proxies' one is refused
    // by its code.
    const OTHER_DNS: u32 = LISTED_DNS + 1;
    let mut next = runtime.configuration.read().unwrap().clone();
    let mut dns = (*next.dns).clone();
    let other = dns.profiles[&LISTED_DNS].clone();
    dns.profiles.insert(OTHER_DNS, other);
    next.dns = Arc::new(dns);
    runtime.apply_configuration(next).unwrap();
    let other = Settings {
        dns_profile_id: Some(i64::from(OTHER_DNS)),
        ..Default::default()
    };
    assert_eq!(
        runtime.validate_i2p_settings(&other),
        Err(I2pSettingsRefusal::Refused(
            NetworkRefusal::BuiltInRouterPathConflict
        ))
    );
    runtime.shutdown().await;
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_route_replacement_fences_old_sessions_and_rotates_identity() {
    use i2p_fixture::{Reason, RouterStore, State};
    use weaver_server_db::persistence::i2p::Settings;

    let (_db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    store
        .save_settings(&Settings {
            inherit_inbound: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let old = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = old.i2p().unwrap();
    assert!(handle.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsSources)
    );
    let first = store.load_identity().await.unwrap().unwrap();
    let caps = runtime.i2p_capabilities();
    assert!(caps.borrow().route.is_some());
    let mut next = runtime.configuration.read().unwrap().clone();
    next.profiles.get_mut(&SOCKS).unwrap().revision += 1;
    runtime.apply_configuration(next).unwrap();
    assert!(caps.borrow().route.is_none());
    assert!(handle.listen().await.is_err());
    runtime.wait_i2p_retired().await;
    assert_eq!(store.load_identity().await.unwrap().unwrap(), first);
    assert!(first.last_shutdown_at.is_none());

    let replacement = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(replacement.i2p().unwrap().listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsSources)
    );
    let second = store.load_identity().await.unwrap().unwrap();
    assert_ne!(first.route, second.route);
    assert!(first.keys != second.keys);
    assert!(handle.listen().await.is_err());
    runtime.shutdown().await;
    let saved = store.load_identity().await.unwrap().unwrap();
    assert!(saved.last_shutdown_at.is_some());
    assert!(saved.keys == second.keys);
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_restart_retires_a_leg_joined_during_the_final_checkpoint() {
    use i2p_fixture::{Reason, State};
    use weaver_server_db::persistence::{i2p::Settings, sql_runtime::StoreDatastore};

    let (db, runtime) = local_router().await;
    let joining = TorrentScope::Category(2);
    let mut saved = runtime.configuration.read().unwrap().clone();
    let policy = saved.policies[&Consumer::Torrent(SCOPE).key()].clone();
    let key = Consumer::Torrent(joining).key();
    saved.consumers.insert(key.clone());
    saved.policies.insert(key, policy);
    runtime.apply_configuration(saved.clone()).unwrap();
    runtime
        .i2p_store()
        .unwrap()
        .save_settings(&Settings {
            inherit_inbound: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let first = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let old = first.i2p().unwrap();
    assert!(old.listen().await.is_err());
    let StoreDatastore::Sqlite { writer_gate, .. } = db.datastore() else {
        unreachable!()
    };
    let held = writer_gate.lock().await;
    let stop = runtime.restart_i2p();
    tokio::pin!(stop);
    tokio::select! {
        () = writer_gate.until_waiting(1) => {}
        () = &mut stop => panic!("checkpoint did not wait for the writer"),
    }
    // A cached leg still belongs to the retiring generation. A different
    // session on that same physical path cannot attach to its stopped owner.
    let joined = runtime.torrent_leg(joining, 0, 1, WAIT).unwrap();
    assert!(
        old.session_state()
            .same_channel(&joined.i2p().unwrap().session_state())
    );
    let mut changed = saved.clone();
    changed.profiles.get_mut(&I2P).unwrap().revision += 1;
    assert!(runtime.apply_configuration(changed).is_err());
    drop(held);
    stop.await;
    runtime.apply_configuration(saved).unwrap();
    let next = runtime.torrent_leg(joining, 0, 1, WAIT).unwrap();
    let current = next.i2p().unwrap();
    assert!(!old.session_state().same_channel(&current.session_state()));
    assert!(current.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsSources)
    );
    runtime.shutdown().await;
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_identity_reset_excludes_starts_until_the_delete_commits() {
    use weaver_server_db::persistence::sql_runtime::StoreDatastore;

    let (db, runtime) = local_router().await;
    let StoreDatastore::Sqlite { writer_gate, .. } = db.datastore() else {
        unreachable!()
    };
    let held = writer_gate.lock().await;
    let reset = runtime.reset_i2p_identity();
    tokio::pin!(reset);
    tokio::select! {
        () = writer_gate.until_waiting(1) => {}
        _ = &mut reset => panic!("identity deletion did not wait for the writer"),
    }
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::pin::pin!(runtime.wait_i2p_retired())
            .poll(&mut cx)
            .is_pending()
    );
    drop(held);
    reset.await.unwrap();
    runtime.wait_i2p_retired().await;
    runtime.shutdown().await;
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_failed_identity_reset_blocks_reuse_until_explicit_retry() {
    use i2p_fixture::{Reason, RouterStore, State};
    use weaver_server_db::persistence::{i2p::Settings, sql_runtime::SqlRuntime};

    let (db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    store
        .save_settings(&Settings {
            inherit_inbound: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let saved = runtime.configuration.read().unwrap().clone();
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(leg.i2p().unwrap().listen().await.is_err());
    let original = store.load_identity().await.unwrap().unwrap();
    let sql = db.datastore();
    SqlRuntime::execute(
        sql.write_exec(),
        "CREATE TRIGGER refuse_delete BEFORE DELETE ON i2p_router
         BEGIN SELECT RAISE(ABORT, 'fixture'); END",
        &[],
    )
    .await
    .unwrap();
    assert!(runtime.reset_i2p_identity().await.is_err());
    runtime.apply_configuration(saved.clone()).unwrap();
    let blocked = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(blocked.i2p().unwrap().listen().await.is_err());
    assert_eq!(runtime.i2p_diagnostics().0, State::Blocked(Reason::Storage));
    assert!(store.load_identity().await.unwrap().unwrap().keys == original.keys);
    runtime.wait_i2p_retired().await;

    SqlRuntime::execute(sql.write_exec(), "DROP TRIGGER refuse_delete", &[])
        .await
        .unwrap();
    runtime.reset_i2p_identity().await.unwrap();
    assert!(store.load_identity().await.unwrap().is_none());
    runtime.apply_configuration(saved).unwrap();
    let retry = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(retry.i2p().unwrap().listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsSources)
    );
    assert!(store.load_identity().await.unwrap().unwrap().keys != original.keys);
    runtime.shutdown().await;
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_route_replacement_revokes_while_a_checkpoint_is_pending() {
    use i2p_fixture::RouterStore;
    use weaver_server_db::persistence::{i2p::Settings, sql_runtime::StoreDatastore};

    let (db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    store
        .save_settings(&Settings {
            inherit_inbound: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(leg.i2p().unwrap().listen().await.is_err());
    let first = store.load_identity().await.unwrap().unwrap();
    let caps = runtime.i2p_capabilities();
    let StoreDatastore::Sqlite { writer_gate, .. } = db.datastore() else {
        unreachable!()
    };
    let held = writer_gate.lock().await;
    let stop = runtime.restart_i2p();
    tokio::pin!(stop);
    tokio::select! {
        () = writer_gate.until_waiting(1) => {}
        () = &mut stop => panic!("checkpoint did not wait for the writer"),
    }
    let mut next = runtime.configuration.read().unwrap().clone();
    next.profiles.get_mut(&SOCKS).unwrap().revision += 1;
    runtime.apply_configuration(next).unwrap();
    assert!(caps.borrow().route.is_none());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        std::pin::pin!(runtime.wait_i2p_retired())
            .poll(&mut cx)
            .is_pending()
    );
    drop(held);
    stop.await;
    let retired = store.load_identity().await.unwrap().unwrap();
    assert!(retired.last_shutdown_at.is_some());
    assert!(first.keys == retired.keys);
    let replacement = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(replacement.i2p().unwrap().listen().await.is_err());
    let second = store.load_identity().await.unwrap().unwrap();
    assert!(second.keys != first.keys);
    assert!(second.last_shutdown_at.is_none());
    runtime.shutdown().await;
    assert!(store.load_identity().await.unwrap().unwrap().keys == second.keys);
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_failed_final_checkpoint_is_visible_and_recoverable() {
    use i2p_fixture::{Reason, RouterStore, State};
    use weaver_server_db::persistence::{i2p::Settings, sql_runtime::SqlRuntime};

    let (db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    store
        .save_settings(&Settings {
            inherit_inbound: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(leg.i2p().unwrap().listen().await.is_err());
    let first = store.load_identity().await.unwrap().unwrap();
    let sql = db.datastore();
    SqlRuntime::execute(
        sql.write_exec(),
        "CREATE TRIGGER refuse_checkpoint BEFORE UPDATE ON i2p_router
         WHEN NEW.last_shutdown_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'fixture'); END",
        &[],
    )
    .await
    .unwrap();
    runtime.restart_i2p().await;
    assert_eq!(runtime.i2p_diagnostics().0, State::Blocked(Reason::Storage));
    assert_eq!(store.load_identity().await.unwrap().unwrap(), first);
    SqlRuntime::execute(sql.write_exec(), "DROP TRIGGER refuse_checkpoint", &[])
        .await
        .unwrap();
    // The settings mutation refreshes the graph after changing the epoch.
    let saved_config = runtime.configuration.read().unwrap().clone();
    runtime.apply_configuration(saved_config).unwrap();
    let retry = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    assert!(retry.i2p().unwrap().listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsSources)
    );
    runtime.shutdown().await;
    let saved = store.load_identity().await.unwrap().unwrap();
    assert!(saved.keys == first.keys);
    assert!(saved.last_shutdown_at.is_some());
    assert_ne!(runtime.i2p_diagnostics().0, State::Blocked(Reason::Storage));
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_reservation_follows_saved_memory_and_disabled_profiles() {
    use weaver_server_base::runtime::hardware_profile::{I2pAllowance, I2pMemory};
    use weaver_server_db::persistence::{encryption::EncryptionKey, i2p::Settings};

    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let mut profile = i2p_at(0);
    profile.host.clear();
    profile.i2p_mode = I2pMode::BuiltIn;
    let confirmed = crate::proxies::I2pFirstEnable {
        egress_id: SYSTEM_EGRESS_ID,
        proxy_ids: vec![],
        dns_profile_id: SYSTEM_DNS_PROFILE_ID,
    };
    db.save_first_i2p_router(&profile, &confirmed).unwrap();
    let policy = I2pAllowance {
        memory_mib: 128,
        ..Default::default()
    };
    let proxies = crate::proxies::ProxyRuntime::with_limits(
        db.clone(),
        tokio::runtime::Handle::current(),
        None,
        policy,
    )
    .unwrap();
    let runtime = &proxies.network;
    assert_eq!(runtime.i2p_allowance(), policy);
    assert_eq!(runtime.i2p_memory(), I2pMemory::Automatic);
    let store = runtime.i2p_store().unwrap();
    let automatic = Settings::default();
    let mut settings = automatic;
    settings.automatic.memory = false;
    settings.router.memory_mib = policy.memory_mib;
    store.save_settings(&settings).await.unwrap();
    assert!(runtime.apply_i2p_limits(automatic, settings).await);
    assert_eq!(runtime.i2p_memory(), I2pMemory::Manual(policy.memory_mib));
    assert!(!runtime.i2p_reload_pending());
    store.save_settings(&automatic).await.unwrap();
    assert!(runtime.apply_i2p_limits(settings, automatic).await);
    assert_eq!(runtime.i2p_memory(), I2pMemory::Automatic);
    assert!(!runtime.i2p_reload_pending());
    // A new ceiling alone applies to the running router.
    settings.router.memory_mib = 192;
    store.save_settings(&settings).await.unwrap();
    assert!(runtime.apply_i2p_limits(automatic, settings).await);
    assert_eq!(runtime.i2p_memory(), I2pMemory::Manual(192));
    proxies.reload().await.unwrap();
    assert_eq!(runtime.i2p_memory(), I2pMemory::Manual(192));
    profile.enabled = false;
    profile.revision += 1;
    db.save_proxy_profile(&profile).unwrap();
    proxies.reload().await.unwrap();
    assert_eq!(runtime.i2p_memory(), I2pMemory::Disabled);
    proxies.stop_all().await;
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_hardware_changes_resize_only_automatic_limits_and_retain_identity() {
    use crate::proxies::Bandwidth;
    use i2p_fixture::RouterStore;
    use weaver_server_base::runtime::hardware_profile::I2pAllowance;
    use weaver_server_db::persistence::i2p::Settings;

    let (_db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    let mut saved = Settings {
        inherit_inbound: false,
        ..Default::default()
    };
    saved.automatic.memory = false;
    saved.router.memory_mib = 128;
    saved.automatic.udp = false;
    saved.router.udp_links = 80;
    store.save_settings(&saved).await.unwrap();
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    assert!(handle.listen().await.is_err());
    let identity = store.load_identity().await.unwrap().unwrap();
    let first = runtime.i2p_diagnostics().1.unwrap().settings;
    assert_eq!(first.limits.links, runtime.i2p_allowance().links);
    assert_eq!(first.udp_links, 80);
    assert_eq!(first.memory_mib, 128);

    let generation = runtime.i2p_capabilities().borrow().generation;
    let mut pinned = saved;
    pinned.automatic.tcp = false;
    pinned.router.limits.links = first.limits.links;
    for (old, next) in [(saved, pinned), (pinned, saved)] {
        store.save_settings(&next).await.unwrap();
        assert!(runtime.apply_i2p_limits(old, next).await);
        assert_eq!(runtime.i2p_capabilities().borrow().generation, generation);
    }

    let policy = I2pAllowance {
        memory_mib: 256,
        profile_mib: 256,
        held_mib: None,
        workers: 2,
        links: 64,
        udp_links: 128,
        addresses: 8,
    };
    runtime.update_i2p_allowance(policy);
    runtime.wait_i2p_retired().await;
    assert!(handle.listen().await.is_err());
    let second = runtime.i2p_diagnostics().1.unwrap().settings;
    assert_eq!(second.limits.links, policy.links);
    assert_eq!(second.addresses, policy.addresses);
    assert_eq!(second.workers, policy.workers);
    assert_eq!(second.udp_links, 80);
    assert_eq!(second.memory_mib, 128);
    assert!(store.load_identity().await.unwrap().unwrap().keys == identity.keys);
    assert!(store.settings().await.unwrap() == saved);

    // Wait for this same generation to process the next rate change.
    // A change to just the overridden ceilings cannot retire it.
    let mut applied = runtime.i2p_applied_rates();
    runtime.update_i2p_allowance(I2pAllowance {
        memory_mib: 192,
        udp_links: 96,
        ..policy
    });
    runtime.update_i2p_bandwidth(
        Some(Bandwidth {
            upload_bps: Some(31 * 1024),
            ..Default::default()
        }),
        None,
    );
    applied.wait_for(|rates| rates.1 == Some(31)).await.unwrap();
    runtime.shutdown().await;
}

#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_inherited_limits_follow_edits_and_recover() {
    use crate::proxies::Bandwidth;
    use i2p_fixture::{Reason, RouterStore, State};
    let (_db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    let set_egress = |download: u64| {
        let mut config = runtime.configuration.read().unwrap().clone();
        let egress = config.egresses.get_mut(&SYSTEM_EGRESS_ID).unwrap();
        egress.download_bps = Some(download * 1024);
        egress.upload_bps = Some(80 * 1024);
        runtime.apply_configuration(config).unwrap();
    };
    let rates = |download: u64, upload: u64| Bandwidth {
        download_bps: Some(download * 1024),
        upload_bps: Some(upload * 1024),
        ..Default::default()
    };
    set_egress(100);
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    // No sources. The owner is alive and accepts rate edits without dialing.
    assert!(handle.listen().await.is_err());
    let before = store.load_identity().await.unwrap().unwrap();
    let mut applied = runtime.i2p_applied_rates();
    assert_eq!(*applied.borrow(), (Some(100), Some(80)));
    runtime.update_i2p_bandwidth(Some(rates(75, 90)), None);
    applied
        .wait_for(|r| *r == (Some(75), Some(80)))
        .await
        .unwrap();
    set_egress(50);
    applied
        .wait_for(|r| *r == (Some(50), Some(80)))
        .await
        .unwrap();
    runtime.update_i2p_bandwidth(None, Some(rates(30, 60)));
    applied
        .wait_for(|r| *r == (Some(30), Some(60)))
        .await
        .unwrap();

    let old = store.settings().await.unwrap();
    let mut explicit = old;
    explicit.inherit_outbound = false;
    explicit.router.limits.outbound_kib = Some(15);
    store.save_settings(&explicit).await.unwrap();
    assert!(runtime.apply_i2p_limits(old, explicit).await);
    runtime.update_i2p_bandwidth(Some(rates(70, 0)), None);
    applied
        .wait_for(|r| *r == (Some(50), Some(15)))
        .await
        .unwrap();

    runtime.update_i2p_bandwidth(Some(rates(0, 90)), None);
    runtime.wait_i2p_retired().await;
    assert!(handle.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NoTransport)
    );
    runtime.update_i2p_bandwidth(Some(rates(40, 90)), None);
    assert!(handle.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsSources)
    );
    assert_eq!(*runtime.i2p_applied_rates().borrow(), (Some(40), Some(15)));
    assert!(store.load_identity().await.unwrap().unwrap().keys == before.keys);
    runtime.shutdown().await;
}

// No tunnel can form, so wait for address creation to begin, then cancel it.
#[cfg(all(feature = "test-support", target_pointer_width = "64"))]
#[tokio::test]
async fn built_in_driver_restarts_on_demand_and_records_a_clean_stop() {
    use i2p_fixture::{Reason, RouterStore, SourceId, State, UnixSeconds};
    use weaver_server_db::persistence::i2p::{
        Bootstrap, ListChange, Settings, Signer, Source, SourceKind,
    };
    use weaver_tunnel::i2p::SessionState;

    let (_db, runtime) = local_router().await;
    let store = runtime.i2p_store().unwrap();
    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    let mut settings = Settings {
        dns_profile_id: Some(i64::from(LISTED_DNS)),
        ..Default::default()
    };
    store.save_settings(&settings).await.unwrap();
    assert!(handle.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::InvalidSources)
    );
    settings.dns_profile_id = None;
    store.save_settings(&settings).await.unwrap();
    assert!(handle.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NoTransport)
    );
    settings.inherit_inbound = false;
    store.save_settings(&settings).await.unwrap();
    assert!(handle.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsSources)
    );
    runtime.interrupt_i2p_transport().await;
    // With the built-in list and no DNS profile chosen for its hosts, none
    // is looked up over any other.
    let built_in = weaver_server_db::persistence::i2p::ListSettings::default();
    store.save_list_settings(built_in).await.unwrap();
    assert!(handle.listen().await.is_err());
    assert_eq!(
        runtime.i2p_diagnostics().0,
        State::Blocked(Reason::NeedsDns)
    );
    without_built_in_list(&runtime).await;

    // An upload no signer signed: the router starts with it and adds nothing.
    let upload = b"not a starter file".to_vec();
    let bootstrap = Bootstrap {
        sources: vec![Source {
            id: SourceId(0),
            kind: SourceKind::Upload,
            location: hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&upload)),
            operator: None,
        }],
        signers: vec![Signer {
            name: "fixture".into(),
            modulus: [129; 512],
            added_at: UnixSeconds(1),
        }],
    };
    store
        .replace_own_list(&bootstrap, Vec::new(), Some(upload.clone()))
        .await
        .unwrap();
    // Whether the running router's names hold `host`.
    let known = |host: &str| runtime.i2p_knows(host);
    let opening = || async {
        let mut state = handle.session_state();
        tokio::select! {
            result = state.wait_for(|s| *s == SessionState::Creating) => drop(result.unwrap()),
            _ = handle.listen() => panic!("session ended before creation"),
        }
        state.wait_for(|s| *s == SessionState::Down).await.unwrap();
    };
    opening().await;
    // The same leg must observe edits without retiring its router.
    let caps = runtime.i2p_capabilities();
    let generation = caps.borrow().generation;
    let mut address = vec![7; 391];
    address[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    let entry = weaver_server_db::persistence::i2p::Name {
        name: "Tracker.i2p".into(),
        address,
    };
    assert!(!known("Tracker.i2p"));
    for adding in [true, false] {
        let change = if adding {
            store
                .set_name(entry.clone().check().unwrap())
                .await
                .unwrap()
        } else {
            store.remove_name(&entry.name, None).await.unwrap()
        };
        assert!(matches!(change, ListChange::Names(_)));
        runtime.apply_i2p_change(change).await;
        assert_eq!(known("tracker.i2p"), adding);
        assert!(caps.borrow().route.is_some());
        assert_eq!(runtime.i2p_capabilities().borrow().generation, generation);
    }
    // Names alone of a new own list reach the same leg, and so does their
    // leaving with it.
    let mut listed = entry;
    listed.name = "listed.i2p".into();
    for names in [vec![listed.check().unwrap()], Vec::new()] {
        let held = !names.is_empty();
        let change = store
            .replace_own_list(&bootstrap, names, Some(upload.clone()))
            .await
            .unwrap();
        assert!(matches!(change, ListChange::ListedNames));
        runtime.apply_i2p_change(change).await;
        assert_eq!(known("listed.i2p"), held);
        assert_eq!(runtime.i2p_capabilities().borrow().generation, generation);
    }
    let before = store.load_identity().await.unwrap().unwrap();
    assert!(before.last_shutdown_at.is_none());
    let mut limited = settings;
    limited.router.limits.inbound_kib = Some(20);
    limited.router.limits.outbound_kib = Some(35);
    limited.inherit_outbound = false;
    store.save_settings(&limited).await.unwrap();
    assert!(runtime.apply_i2p_limits(settings, limited).await);
    assert!(runtime.i2p_diagnostics().1.is_some());
    let mut resized = limited;
    resized.automatic.udp = false;
    resized.router.udp_links += 1;
    assert!(!runtime.apply_i2p_limits(limited, resized).await);
    runtime.interrupt_i2p_transport().await;
    assert!(runtime.i2p_diagnostics().1.is_none());
    opening().await;
    assert!(runtime.i2p_diagnostics().1.is_some());
    runtime.shutdown().await;
    let after = store.load_identity().await.unwrap().unwrap();
    assert!(after.last_shutdown_at.is_some());
    assert!(after.keys == before.keys);
}

#[tokio::test]
async fn shutdown_rejects_a_first_built_in_leg_created_after_the_drain() {
    let (_db, runtime) = local_router().await;
    runtime.shutdown().await;
    assert!(runtime.torrent_leg(SCOPE, 0, 1, WAIT).is_err());
    assert!(runtime.i2p_diagnostics().1.is_none());
}

// With no list in effect a built-in leg fails closed. A draft cannot
// start a second router with the installed identity.
#[tokio::test]
async fn a_built_in_i2p_proxy_without_sources_never_uses_sam() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let Fixture {
        runtime, bridge, ..
    } = fixture;
    let mut config = runtime.configuration.read().unwrap().clone();
    let profile = config.profiles.get_mut(&I2P).unwrap();
    profile.i2p_mode = I2pMode::BuiltIn;
    profile.host.clear();
    profile.port = 0;
    profile.revision += 1;
    runtime.apply_configuration(config).unwrap();
    without_built_in_list(&runtime).await;

    let direct = Route {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Direct,
        }],
        failover: Failover::default(),
    };
    let probe = runtime
        .test_via(
            &direct,
            SYSTEM_DNS_PROFILE_ID,
            TestSubject::Proxy(I2P),
            None,
        )
        .await
        .unwrap();
    assert_eq!(probe.len(), 1);
    assert_eq!(probe[0].outcome, Err(ProxyFault::I2pBuiltinUnavailable));
    let through = Route {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id: I2P }],
                direct_fallback: false,
            },
        }],
        failover: Failover::default(),
    };
    let tests = runtime
        .test_via(
            &through,
            SYSTEM_DNS_PROFILE_ID,
            TestSubject::Route,
            Some(("tracker.i2p".into(), 80)),
        )
        .await
        .unwrap();
    assert_eq!(tests.len(), 1);
    assert_eq!(tests[0].outcome, Err(ProxyFault::I2pBuiltinUnavailable));
    assert_eq!(tests[0].failing_proxy, Some(I2P));
    assert_eq!(
        ProxyFault::I2pBuiltinUnavailable.code().as_str(),
        NetworkRefusal::ProxyI2pBuiltinUnavailable.code().as_str()
    );

    let leg = runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    assert!(
        handle
            .open(
                weaver_tunnel::i2p::Peer::Hash(weaver_tunnel::i2p::DestHash::new([8; 32])),
                0,
                weaver_tunnel::i2p::session::Caller::SHARED,
                weaver_tunnel::i2p::session::FirstBytes::NONE,
            )
            .await
            .is_err()
    );
    assert_eq!(
        *handle.session_state().borrow(),
        weaver_tunnel::i2p::SessionState::Down
    );
    assert!(bridge.state(|state| state.commands().is_empty()));
    runtime.shutdown().await;
}

#[tokio::test]
async fn built_in_relay_requires_the_saved_path_and_matching_public_port() {
    use weaver_server_db::persistence::i2p::{Reachability, Settings};
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let runtime = &fixture.runtime;
    let mut config = runtime.configuration.read().unwrap().clone();
    let profile = config.profiles.get_mut(&I2P).unwrap();
    profile.i2p_mode = I2pMode::BuiltIn;
    profile.host.clear();
    profile.port = 0;
    profile.revision += 1;
    runtime.apply_configuration(config).unwrap();
    let key = runtime.i2p_route_key().unwrap();
    let mut settings = Settings::default();
    settings.router.relay = Some(Default::default());
    // Auto may discover the endpoint on this direct saved route. Explicit
    // publication requires the operator's matching public address and port.
    runtime.validate_i2p_settings(&settings).unwrap();
    settings.reachability = Reachability::Published;
    assert_eq!(
        runtime.validate_i2p_settings(&settings),
        Err(I2pSettingsRefusal::Mismatch(
            I2pRouteMismatch::EndpointMissing
        ))
    );
    settings.public_endpoint = Some((key, ([127, 0, 0, 1], 17777).into()));
    assert_eq!(
        runtime.validate_i2p_settings(&settings),
        Err(I2pSettingsRefusal::Invalid)
    );
    // Validation is purely local. This assertion never goes to the store.
    settings.public_endpoint = Some((key, ([8, 8, 8, 8], 17777).into()));
    settings.listen_port = Some(17776);
    assert_eq!(
        runtime.validate_i2p_settings(&settings),
        Err(I2pSettingsRefusal::Mismatch(
            I2pRouteMismatch::ListenPortDiffers
        ))
    );
    settings.listen_port = Some(17777);
    runtime.validate_i2p_settings(&settings).unwrap();
    settings.reachability = Reachability::Firewalled;
    assert_eq!(
        runtime.validate_i2p_settings(&settings),
        Err(I2pSettingsRefusal::Mismatch(I2pRouteMismatch::Firewalled))
    );
    settings.reachability = Reachability::Auto;
    let mut config = runtime.configuration.read().unwrap().clone();
    config.policies.remove(&Consumer::Torrent(SCOPE).key());
    runtime.apply_configuration(config).unwrap();
    assert_eq!(
        runtime.validate_i2p_settings(&settings),
        Err(I2pSettingsRefusal::Mismatch(I2pRouteMismatch::NoPath))
    );
    assert!(nothing_asked(&fixture.dns));
    assert!(fixture.bridge.state(|state| state.commands().is_empty()));
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_published_relay_names_its_route_by_the_current_key_only() {
    use sha2::{Digest, Sha256};
    use weaver_server_db::persistence::i2p::{Reachability, Settings};
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let runtime = &fixture.runtime;
    let mut config = runtime.configuration.read().unwrap().clone();
    let profile = config.profiles.get_mut(&I2P).unwrap();
    profile.i2p_mode = I2pMode::BuiltIn;
    profile.host.clear();
    profile.port = 0;
    profile.revision += 1;
    runtime.apply_configuration(config).unwrap();
    let key = runtime.i2p_route_key().unwrap();
    let mut settings = Settings::default();
    settings.router.relay = Some(Default::default());
    settings.reachability = Reachability::Published;
    settings.listen_port = Some(17777);
    let endpoint = ([8, 8, 8, 8], 17777).into();
    settings.public_endpoint = Some((key, endpoint));
    runtime.validate_i2p_settings(&settings).unwrap();
    // The route as an earlier build named it: a hash of its debug text.
    let config = runtime.configuration.read().unwrap().clone();
    let dns = config.profiles[&I2P].dns_profile_id;
    for (id, egress) in &config.egresses {
        let text = format!("i2p-v1:{id}:{:?}:[]:{dns}", Some(&egress.binding));
        let mut earlier = key;
        earlier.0 = Sha256::digest(text.as_bytes()).into();
        assert!(earlier != key);
        settings.public_endpoint = Some((earlier, endpoint));
        assert_eq!(
            runtime.validate_i2p_settings(&settings),
            Err(I2pSettingsRefusal::Mismatch(
                I2pRouteMismatch::EndpointStale
            )),
            "{text}"
        );
    }
    assert!(nothing_asked(&fixture.dns));
    runtime.shutdown().await;
}

// Reads `stream` until it ends: what is read before it ends, then how.
async fn ended(stream: weaver_tunnel::pipe::DialedStream) -> std::io::Result<usize> {
    use tokio::io::AsyncReadExt;
    stream.into_tunnel().read(&mut [0; 16]).await
}

// The leg's handle reaches a peer by its hash and by its whole destination:
// each is handed to the router as it is, with no lookup at the bridge, the
// route's servers or this machine's. What it opens is the route's, and ends
// when the route lets the leg go.
#[tokio::test]
async fn the_legs_handle_reaches_a_hash_or_a_destination_as_the_route_does() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    let (peer, listening) = peer_at(&fixture.bridge, "site.i2p").await;
    let destination = peer.local_destination().unwrap();

    let by_hash = handle
        .open(
            weaver_tunnel::i2p::Peer::Hash(destination.hash()),
            0,
            weaver_tunnel::i2p::session::Caller::SHARED,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
    let _hashed = listening.accept().await.unwrap();
    let by_destination = handle
        .open(
            weaver_tunnel::i2p::Peer::Destination(&destination),
            0,
            weaver_tunnel::i2p::session::Caller::SHARED,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
    let _whole = listening.accept().await.unwrap();

    let connects = commands_like(&fixture.bridge, "STREAM CONNECT");
    assert_eq!(connects.len(), 2, "{connects:?}");
    assert!(connects[0].contains(&format!(
        "DESTINATION={}",
        weaver_tunnel::i2p::B32Host::b32_host(&destination.hash())
    )));
    assert!(connects[1].contains(&format!("DESTINATION={}", destination.as_base64())));
    assert!(
        commands_like(&fixture.bridge, "NAMING LOOKUP")
            .iter()
            .all(|line| line.contains("NAME=ME")),
    );
    assert!(nothing_asked(&fixture.dns));
    for dialed in [&by_hash, &by_destination] {
        assert_eq!(dialed.path.proxies, [I2P]);
        // The bridge connection is the leg's own socket, so the stream
        // carries its read mark.
        assert_eq!(dialed.read_mark.is_some(), MARKS);
    }

    leg.stage.revoke();
    for dialed in [by_hash, by_destination] {
        assert!(!matches!(ended(dialed.stream).await, Ok(read) if read > 0));
    }
    let Err(error) = handle
        .open(
            weaver_tunnel::i2p::Peer::Hash(destination.hash()),
            0,
            weaver_tunnel::i2p::session::Caller::SHARED,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        )
        .await
    else {
        panic!("a revoked leg's handle opened a stream");
    };
    assert!(matches!(error, DialError::Skipped(_)), "{error}");
    assert_eq!(commands_like(&fixture.bridge, "STREAM CONNECT").len(), 2);
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    fixture.runtime.shutdown().await;
}

// An edit to the route's I2P proxy lets the leg go, and what the leg's
// handle opened ends with it.
#[tokio::test]
async fn a_route_edit_ends_what_the_legs_handle_opened() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    let (peer, listening) = peer_at(&fixture.bridge, "site.i2p").await;
    let dialed = handle
        .open(
            weaver_tunnel::i2p::Peer::Hash(peer.local_hash().unwrap()),
            0,
            weaver_tunnel::i2p::session::Caller::SHARED,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
    let _accepted = listening.accept().await.unwrap();

    let mut config = fixture.runtime.configuration.read().unwrap().clone();
    config.profiles.get_mut(&I2P).unwrap().revision += 1;
    fixture.runtime.apply_configuration(config).unwrap();

    assert!(leg.stage.is_revoked());
    assert!(!matches!(ended(dialed.stream).await, Ok(read) if read > 0));
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    fixture.runtime.shutdown().await;
}

// A peer that reaches the leg's destination is named by its hash, through
// the leg's handle and through the leg's inbound side alike.
#[tokio::test]
async fn a_peer_accepted_through_the_route_is_named_by_its_hash() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let leg = fixture.runtime.torrent_leg(SCOPE, 0, 1, WAIT).unwrap();
    let handle = leg.i2p().unwrap();
    let (peer, _peer_listening) = peer_at(&fixture.bridge, "peer.i2p").await;
    let by_handle = handle.listen().await.unwrap();
    let weaver_tunnel::i2p::SessionState::Up(session) = handle.session_state().borrow().clone()
    else {
        panic!("a listening leg has its session up");
    };
    let me = session.destination.hash();
    let named = |listener: Box<dyn weaver_tunnel::pipe::InboundListener>| {
        let (bridge, peer) = (&fixture.bridge, &peer);
        async move {
            bridge
                .wait_for(|state| state.waiting_accepts(me) == 1)
                .await;
            let _dialed = weaver_tunnel::i2p::I2pLeg::open(
                peer,
                weaver_tunnel::i2p::Peer::Hash(me),
                0,
                weaver_tunnel::i2p::session::Caller::SHARED,
                weaver_tunnel::i2p::session::FirstBytes::NONE,
            )
            .await
            .unwrap();
            let (accepted, named) = listener.accept_identified().await.unwrap();
            assert_eq!(accepted.read_mark.is_some(), MARKS);
            drop(listener);
            // The listener's next accept goes with it.
            bridge
                .wait_for(|state| state.waiting_accepts(me) == 0)
                .await;
            named
        }
    };
    let expected = Some(PeerIdentity::I2p(peer.local_hash().unwrap()));
    assert_eq!(named(by_handle).await, expected);
    let by_inbound = leg
        .dialer()
        .inbound()
        .unwrap()
        .listen(0, false)
        .await
        .unwrap();
    assert_eq!(named(by_inbound).await, expected);
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    fixture.runtime.shutdown().await;
}

// The destination the site at `name` saw a stream of `consumer` come from.
async fn asks_as(
    fixture: &Fixture,
    listening: &dyn weaver_tunnel::pipe::InboundListener,
    consumer: Consumer,
) -> weaver_tunnel::i2p::DestHash {
    let route = fixture.runtime.route(consumer, 1, WAIT).unwrap();
    let site = target("site.i2p");
    let (dialed, accepted) = tokio::join!(route.weighted.dial(&site), listening.accept());
    drop((dialed.unwrap(), accepted.unwrap()));
    let connect = commands_like(&fixture.bridge, "STREAM CONNECT");
    let id = connect
        .last()
        .unwrap()
        .split(' ')
        .find_map(|field| field.strip_prefix("ID="))
        .unwrap();
    let destination = fixture.bridge.state(|state| state.session_destination(id));
    destination.unwrap().hash()
}

// On one router, torrents, browsing, and feeds with searches each have a
// destination of their own, and each keeps it.
#[tokio::test]
async fn each_tenant_of_a_router_has_a_destination_of_its_own() {
    let fixture = fixture(Rung::Proxy { id: I2P }, vec![]).await;
    let mut config = fixture.runtime.configuration.read().unwrap().clone();
    let [search, feed] = FETCHING;
    for consumer in [search, feed, Consumer::I2pBrowsing] {
        config.consumers.insert(consumer.key());
        config
            .policies
            .insert(consumer.key(), torrent_route(Rung::Proxy { id: I2P }));
    }
    fixture.runtime.apply_configuration(config).unwrap();
    let (peer, listening) = peer_at(&fixture.bridge, "site.i2p").await;
    // A tenant that asked for nothing has no session.
    assert_eq!(fixture.bridge.state(|state| state.session_ids().len()), 1);
    let mut seen = Vec::new();
    for consumer in [
        Consumer::Torrent(SCOPE),
        Consumer::I2pBrowsing,
        feed,
        search,
        Consumer::I2pBrowsing,
    ] {
        seen.push(asks_as(&fixture, &*listening, consumer).await);
    }
    let [torrents, browsing, feeds, searches, again] = seen[..] else {
        panic!("{seen:?}")
    };
    assert_eq!(feeds, searches);
    assert_eq!(browsing, again);
    assert!(torrents != browsing && torrents != feeds && browsing != feeds);
    // The peer's session, and one for each tenant.
    assert_eq!(fixture.bridge.state(|state| state.session_ids().len()), 4);
    weaver_tunnel::TunnelProvider::shutdown(&peer).await;
    fixture.runtime.shutdown().await;
}

fn built_in() -> ProxyProfile {
    let mut profile = i2p_at(0);
    profile.host.clear();
    profile.i2p_mode = I2pMode::BuiltIn;
    profile
}

#[tokio::test]
async fn browsing_has_a_route_only_over_the_one_path_to_the_built_in_router() {
    use crate::proxies::network_runtime::BrowsingUnrouted;

    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let torrent = Consumer::Torrent(SCOPE).key();
    let feed = Consumer::Rss(FEED).key();
    let configure = |routes: &[(&String, Rung)], i2p: ProxyProfile| {
        let mut config = runtime.configuration.write().unwrap();
        config.profiles = HashMap::from([(SOCKS, proxy()), (I2P, i2p)]);
        config.policies = routes
            .iter()
            .map(|(consumer, rung)| ((*consumer).clone(), torrent_route(rung.clone())))
            .collect();
    };
    let (alone, beneath) = (
        Rung::Proxy { id: I2P },
        Rung::Chain {
            ids: vec![SOCKS, I2P],
        },
    );
    let none = Err(BrowsingUnrouted::NoPath);
    configure(&[], built_in());
    assert_eq!(runtime.i2p_browsing_routed(), none);
    configure(&[(&torrent, Rung::Proxy { id: SOCKS })], built_in());
    assert_eq!(runtime.i2p_browsing_routed(), none);
    // Another router's bridge, or a built-in proxy that is off, is none.
    configure(&[(&torrent, alone.clone())], i2p_at(7656));
    assert_eq!(runtime.i2p_browsing_routed(), none);
    let off = ProxyProfile {
        enabled: false,
        ..built_in()
    };
    configure(&[(&torrent, alone.clone())], off);
    assert_eq!(runtime.i2p_browsing_routed(), none);

    configure(
        &[(&torrent, alone.clone()), (&feed, beneath.clone())],
        built_in(),
    );
    assert_eq!(
        runtime.i2p_browsing_routed(),
        Err(BrowsingUnrouted::PathsDiffer)
    );
    configure(&[(&torrent, beneath.clone()), (&feed, beneath)], built_in());
    assert_eq!(runtime.i2p_browsing_routed(), Ok(()));
    configure(&[(&torrent, alone)], built_in());
    assert_eq!(runtime.i2p_browsing_routed(), Ok(()));
}

struct OpenGate;

impl crate::proxies::browsing_proxy::Gate for OpenGate {
    fn admit(
        &self,
        _: std::net::SocketAddr,
        _: Option<&crate::proxies::browsing_proxy::HeaderValue>,
    ) -> crate::proxies::browsing_proxy::Admission {
        crate::proxies::browsing_proxy::Admission::Granted
    }
}

impl crate::proxies::browsing_proxy::BrowsingGate for OpenGate {
    fn with_login(
        &self,
        _: Option<weaver_server_db::persistence::i2p::BrowsingLogin>,
    ) -> Arc<dyn crate::proxies::browsing_proxy::Gate> {
        Arc::new(OpenGate)
    }
}

// The listener follows the settings and the routes: closed until browsing is
// on and has a route, on the path of the routes when it opens, told apart
// when its port is taken, and closed again with either.
#[tokio::test]
async fn the_browsing_listener_follows_its_settings_and_the_routes() {
    use crate::proxies::network_runtime::{BrowsingBindFault, BrowsingListener};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weaver_server_db::persistence::i2p::BrowsingSettings;

    let db = Database::open_in_memory().unwrap();
    let runtime =
        crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let network = runtime.network.clone();
    without_built_in_list(&network).await;
    let state = Arc::clone(network.i2p_browsing());
    let mut listener = state.listener();
    let serving = tokio::spawn(network.clone().serve_i2p_browsing(Arc::new(OpenGate)));

    // Its port is held by another until it is let go.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = taken.local_addr().unwrap();
    let mut settings = BrowsingSettings {
        enabled: true,
        port: at.port().try_into().unwrap(),
        ..Default::default()
    };
    let store = network.i2p_browsing_store();
    store.save_settings(&settings).await.unwrap();
    runtime.reload().await.unwrap();
    // On, with no route: it says why, and has not listened.
    assert!(network.i2p_browsing_routed().is_err());
    assert!(network.route(Consumer::I2pBrowsing, 1, WAIT).is_err());
    assert_eq!(*listener.borrow(), BrowsingListener::Off);

    let confirmed = crate::proxies::I2pFirstEnable {
        egress_id: SYSTEM_EGRESS_ID,
        proxy_ids: vec![],
        dns_profile_id: SYSTEM_DNS_PROFILE_ID,
    };
    let router = db.save_first_i2p_router(&built_in(), &confirmed).unwrap();
    runtime.reload().await.unwrap();
    let failed = BrowsingListener::Failed(BrowsingBindFault::PortInUse);
    listener.wait_for(|now| *now == failed).await.unwrap();
    // Its route ends in the built-in router and nowhere else.
    let policy = network.configuration.read().unwrap().policies[&Consumer::I2pBrowsing.key()]
        .route()
        .legs;
    let [leg] = &policy[..] else {
        panic!("{policy:?}")
    };
    assert!(
        matches!(&leg.path, LegPath::Ladder { rungs, direct_fallback: false }
            if *rungs == [Rung::Proxy { id: router.id }]),
        "{leg:?}"
    );

    drop(taken);
    state.settings_saved();
    listener
        .wait_for(|now| *now == BrowsingListener::Listening)
        .await
        .unwrap();
    let mut browser = tokio::net::TcpStream::connect(at).await.unwrap();
    browser
        .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut answer = String::new();
    browser.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 403 "), "{answer}");

    settings.enabled = false;
    store.save_settings(&settings).await.unwrap();
    runtime.reload().await.unwrap();
    listener
        .wait_for(|now| *now == BrowsingListener::Off)
        .await
        .unwrap();
    assert!(network.route(Consumer::I2pBrowsing, 1, WAIT).is_err());
    serving.abort();
    runtime.stop_all().await;
}
