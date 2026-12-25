// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use weaver_server_speedtest::speed_test::runner::HandClock;
use weaver_tunnel::pipe::Dialer;

use super::discovery::{
    DiscoverySocket, FetchRefused, FoundBy, FoundServer, MetadataFetch, MetadataRequest,
    RoutedMetadata, SEARCH_ASKS_AGAIN, SEARCH_KEEPS, SEARCH_LISTENS, SearchHost, SearchOutcome,
    SearchState, ServerSearch, ServerSearches, SocketKind, SocketRefused,
};
use super::tests::proxy;
use crate::Database;
use crate::persistence::encryption::EncryptionKey;
use crate::proxies::{
    Consumer, DiscoveredInterface, EgressBinding, EgressInterface, InterfaceAddress,
    InterfaceSnapshot, LegPath, ProxiesNetworkPersistenceQueries, ProxiesPersistenceQueries,
    ProxyProfile, ProxyRuntime, RouteLeg, RoutingPolicy, Rung,
};

const UUID: &str = "urn:uuid:4c4c4544-0051-4e10-8057-b7c04f4e3232";

// The test's end of one socket a search opened.
struct Wire {
    kind: SocketKind,
    address: Ipv4Addr,
    asked: mpsc::UnboundedReceiver<Vec<u8>>,
    answers: mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
}

impl Wire {
    async fn asked(&mut self) -> Vec<u8> {
        self.asked.recv().await.expect("the search is asking")
    }

    fn answer(&self, datagram: &[u8], from: &str) {
        self.answers
            .send((datagram.to_vec(), from.parse().unwrap()))
            .expect("the search is listening");
    }
}

struct WireSocket {
    asked: mpsc::UnboundedSender<Vec<u8>>,
    answers: mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>,
}

#[async_trait::async_trait]
impl DiscoverySocket for WireSocket {
    async fn send_to(&mut self, datagram: &[u8], _: SocketAddr) -> Result<(), SocketRefused> {
        self.asked
            .send(datagram.to_vec())
            .map_err(|_| SocketRefused::Closed)
    }

    async fn recv_from(&mut self, buf: &mut [u8]) -> Result<(usize, SocketAddr), SocketRefused> {
        let (datagram, from) = self.answers.recv().await.ok_or(SocketRefused::Closed)?;
        buf[..datagram.len()].copy_from_slice(&datagram);
        Ok((datagram.len(), from))
    }
}

// A host with sockets in memory.
struct MemoryHost {
    interfaces: InterfaceSnapshot,
    refuses: Option<SocketRefused>,
    wires: mpsc::UnboundedSender<Wire>,
}

impl SearchHost for MemoryHost {
    fn interfaces(&self) -> InterfaceSnapshot {
        self.interfaces.clone()
    }

    fn bind(
        &self,
        _: &dyn Dialer,
        kind: SocketKind,
        address: Ipv4Addr,
    ) -> Result<Box<dyn DiscoverySocket>, SocketRefused> {
        if let Some(why) = self.refuses {
            return Err(why);
        }
        let (asked_tx, asked) = mpsc::unbounded_channel();
        let (answers, answers_rx) = mpsc::unbounded_channel();
        self.wires
            .send(Wire {
                kind,
                address,
                asked,
                answers,
            })
            .expect("the test holds the host");
        Ok(Box::new(WireSocket {
            asked: asked_tx,
            answers: answers_rx,
        }))
    }
}

fn interface(name: &str, address: &str, prefix: u8) -> DiscoveredInterface {
    DiscoveredInterface {
        name: name.into(),
        index: Some(1),
        up: true,
        addresses: vec![InterfaceAddress {
            address: address.parse().unwrap(),
            prefix: Some(prefix),
            deprecated: false,
            tentative: false,
        }],
    }
}

// No server has anything to say of itself.
struct NoMetadata;

#[async_trait::async_trait]
impl MetadataFetch for NoMetadata {
    async fn post(&self, _: &MetadataRequest) -> Result<Vec<u8>, FetchRefused> {
        Err(FetchRefused::Unreachable)
    }
}

struct Lab {
    runtime: Arc<ProxyRuntime>,
    clock: HandClock,
    wires: mpsc::UnboundedReceiver<Wire>,
    searches: ServerSearches,
}

impl Lab {
    async fn new() -> Self {
        Self::over(&database(), None, |_| Arc::new(NoMetadata)).await
    }

    async fn over(
        db: &Database,
        refuses: Option<SocketRefused>,
        metadata: impl FnOnce(&Arc<ProxyRuntime>) -> Arc<dyn MetadataFetch>,
    ) -> Self {
        let runtime = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
        runtime.network.reload().await.unwrap();
        let (wires_tx, wires) = mpsc::unbounded_channel();
        let clock = HandClock::new();
        let host = MemoryHost {
            // A home network, and a public address no search asks from.
            interfaces: InterfaceSnapshot {
                interfaces: vec![
                    interface("lan0", "192.168.1.2", 24),
                    interface("wan0", "198.51.100.2", 24),
                ],
                error: None,
            },
            refuses,
            wires: wires_tx,
        };
        let searches = ServerSearches::over(
            Arc::clone(&runtime.network),
            Arc::new(host),
            metadata(&runtime),
            clock.clock(),
        );
        Self {
            runtime,
            clock,
            wires,
            searches,
        }
    }

    // The sockets of the search just started: mDNS, then WS-Discovery.
    async fn sockets(&mut self) -> (Wire, Wire) {
        let mdns = self.wires.recv().await.unwrap();
        let wsd = self.wires.recv().await.unwrap();
        assert_eq!(
            (mdns.kind, wsd.kind),
            (SocketKind::MdnsV4, SocketKind::WsDiscoveryV4)
        );
        for wire in [&mdns, &wsd] {
            assert_eq!(wire.address, Ipv4Addr::new(192, 168, 1, 2));
        }
        (mdns, wsd)
    }

    async fn done(&self) -> ServerSearch {
        self.searches
            .until(|search| search.state == SearchState::Done)
            .await
    }

    // Open sockets, and how many were ever opened.
    fn ledger(&self) -> (u32, u64) {
        let count = self.runtime.network.search_sockets().count();
        (count.open, count.opened)
    }

    async fn close(self) {
        self.runtime.stop_all().await;
    }
}

fn database() -> Database {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    db
}

// A database whose search leaves through one proxy, and no other way.
fn through_a_proxy(enabled: bool) -> Database {
    let db = database();
    let proxy = db
        .save_proxy_profile(&ProxyProfile { enabled, ..proxy() })
        .unwrap();
    let policy = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id: proxy.id }],
                direct_fallback: false,
            },
        }],
        ..RoutingPolicy::default()
    };
    db.save_proxy_routing_policy(Consumer::ShareDiscovery, &policy)
        .unwrap();
    db
}

fn dns_name(labels: &[&str]) -> Vec<u8> {
    let mut wire = Vec::new();
    for label in labels {
        wire.push(u8::try_from(label.len()).unwrap());
        wire.extend_from_slice(label.as_bytes());
    }
    wire.push(0);
    wire
}

fn record(name: &[&str], kind: u16, class: u16, rdata: &[u8]) -> Vec<u8> {
    let mut bytes = dns_name(name);
    bytes.extend_from_slice(&kind.to_be_bytes());
    bytes.extend_from_slice(&class.to_be_bytes());
    bytes.extend_from_slice(&120u32.to_be_bytes());
    bytes.extend_from_slice(&u16::try_from(rdata.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(rdata);
    bytes
}

// The mDNS answer of a server that tells everything at once.
fn mdns_answer(name: &str, address: &str) -> Vec<u8> {
    let IpAddr::V4(address) = address.parse().unwrap() else {
        panic!("an IPv4 address");
    };
    let mut srv = vec![0; 4];
    srv.extend_from_slice(&445u16.to_be_bytes());
    srv.extend_from_slice(&dns_name(&[name, "local"]));
    let mut message = vec![0, 0, 0x84, 0, 0, 0, 0, 1, 0, 0, 0, 2];
    message.extend(record(
        &["_smb", "_tcp", "local"],
        12,
        1,
        &dns_name(&[name, "_smb", "_tcp", "local"]),
    ));
    message.extend(record(&[name, "_smb", "_tcp", "local"], 33, 0x8001, &srv));
    message.extend(record(&[name, "local"], 1, 0x8001, &address.octets()));
    message
}

fn soap(action: &str, relates_to: &str, body: &str) -> Vec<u8> {
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?><soap:Envelope
 xmlns:soap="http://www.w3.org/2003/05/soap-envelope"
 xmlns:wsa="http://schemas.xmlsoap.org/ws/2004/08/addressing"
 xmlns:wsd="http://schemas.xmlsoap.org/ws/2005/04/discovery"
 xmlns:wsx="http://schemas.xmlsoap.org/ws/2004/09/mex"
 xmlns:wsdp="http://schemas.xmlsoap.org/ws/2006/02/devprof"
 xmlns:pub="http://schemas.microsoft.com/windows/pub/2005/07"><soap:Header>
<wsa:Action>{action}</wsa:Action><wsa:RelatesTo>{relates_to}</wsa:RelatesTo></soap:Header>
<soap:Body>{body}</soap:Body></soap:Envelope>"#
    )
    .into_bytes()
}

// The answer to `probe`, a WS-Discovery question a search sent.
fn wsd_answer(probe: &[u8], xaddrs: &str) -> Vec<u8> {
    let probe = std::str::from_utf8(probe).unwrap();
    let (_, id) = probe.split_once("<wsa:MessageID>").unwrap();
    let (id, _) = id.split_once("</wsa:MessageID>").unwrap();
    soap(
        "http://schemas.xmlsoap.org/ws/2005/04/discovery/ProbeMatches",
        id,
        &format!(
            "<wsd:ProbeMatches><wsd:ProbeMatch><wsa:EndpointReference><wsa:Address>{UUID}\
             </wsa:Address></wsa:EndpointReference><wsd:Types>wsdp:Device pub:Computer\
             </wsd:Types><wsd:XAddrs>{xaddrs}</wsd:XAddrs></wsd:ProbeMatch></wsd:ProbeMatches>"
        ),
    )
}

fn metadata(computer: &str) -> Vec<u8> {
    let devices = "http://schemas.xmlsoap.org/ws/2006/02/devprof";
    soap(
        "http://schemas.xmlsoap.org/ws/2004/09/transfer/GetResponse",
        "",
        &format!(
            r#"<wsx:Metadata><wsx:MetadataSection Dialect="{devices}/Relationship">
<wsdp:Relationship Type="{devices}/host"><wsdp:Host><wsdp:Types>pub:Computer</wsdp:Types>
<pub:Computer>{computer}</pub:Computer></wsdp:Host></wsdp:Relationship>
</wsx:MetadataSection></wsx:Metadata>"#
        ),
    )
}

fn named<'a>(search: &'a ServerSearch, name: &str) -> Option<&'a FoundServer> {
    search
        .servers
        .iter()
        .find(|server| server.name.as_deref() == Some(name))
}

#[tokio::test]
async fn a_route_with_a_proxy_opens_no_socket() {
    let mut lab = Lab::over(&through_a_proxy(true), None, |_| Arc::new(NoMetadata)).await;
    lab.searches.start().unwrap();
    let search = lab.done().await;
    assert_eq!(search.outcome, Some(SearchOutcome::RouteCannotDiscover));
    assert_eq!(search.servers, []);
    assert_eq!(lab.ledger(), (0, 0));
    assert!(lab.wires.try_recv().is_err());
    lab.close().await;
}

// The search is held to one interface, which this host does not have.
#[tokio::test]
async fn a_route_that_is_down_opens_no_socket() {
    let db = database();
    let egress = db
        .create_egress_interface(&EgressInterface {
            id: 0,
            name: "Home".into(),
            binding: EgressBinding::Interface {
                name: "weaver-absent0".into(),
            },
            ..EgressInterface::system()
        })
        .unwrap();
    let policy = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: egress.id,
            weight: 100,
            path: LegPath::Direct,
        }],
        ..RoutingPolicy::default()
    };
    db.save_proxy_routing_policy(Consumer::ShareDiscovery, &policy)
        .unwrap();
    let mut lab = Lab::over(&db, None, |_| Arc::new(NoMetadata)).await;
    lab.searches.start().unwrap();
    let search = lab.done().await;
    assert_eq!(search.outcome, Some(SearchOutcome::RouteDown));
    assert_eq!(lab.ledger(), (0, 0));
    assert!(lab.wires.try_recv().is_err());
    lab.close().await;
}

#[tokio::test]
async fn a_host_that_opens_no_socket_is_told_apart() {
    let lab = Lab::over(&database(), Some(SocketRefused::NotPermitted), |_| {
        Arc::new(NoMetadata)
    })
    .await;
    lab.searches.start().unwrap();
    assert_eq!(lab.done().await.outcome, Some(SearchOutcome::SocketRefused));
    assert_eq!(lab.ledger().0, 0);
    lab.close().await;
}

#[tokio::test]
async fn a_server_that_answers_both_questions_is_one_server() {
    let mut lab = Lab::new().await;
    assert_eq!(lab.searches.current(), ServerSearch::default());
    let started = lab.searches.start().unwrap();
    assert_eq!(
        (started.state, started.outcome),
        (SearchState::Running, None)
    );
    let (mut mdns, mut wsd) = lab.sockets().await;
    mdns.asked().await;
    let probe = wsd.asked().await;
    assert_eq!(lab.ledger(), (2, 2));

    wsd.answer(&wsd_answer(&probe, ""), "192.168.1.20:3702");
    lab.searches.until(|search| search.servers.len() == 1).await;
    mdns.answer(&mdns_answer("nas", "192.168.1.20"), "192.168.1.20:5353");
    mdns.answer(&mdns_answer("attic", "192.168.1.21"), "192.168.1.21:5353");
    lab.searches
        .until(|search| named(search, "attic").is_some())
        .await;

    // It asks once more after a second, then listens to its end.
    lab.clock.advance(SEARCH_ASKS_AGAIN);
    mdns.asked().await;
    wsd.asked().await;
    lab.clock.advance(SEARCH_LISTENS - SEARCH_ASKS_AGAIN);
    let search = lab.done().await;
    assert_eq!(
        (search.outcome, search.dropped),
        (Some(SearchOutcome::Ok), 0)
    );
    assert_eq!(search.servers.len(), 2);
    let nas = named(&search, "nas").unwrap();
    assert_eq!(nas.addresses, ["192.168.1.20".parse::<IpAddr>().unwrap()]);
    assert_eq!(nas.port, 445);
    assert_eq!(nas.via, [FoundBy::Mdns, FoundBy::WsDiscovery]);
    assert_eq!(named(&search, "attic").unwrap().via, [FoundBy::Mdns]);
    // Its sockets are closed before it is done.
    assert_eq!(lab.ledger(), (0, 2));
    while mdns.asked.recv().await.is_some() {}
    while wsd.asked.recv().await.is_some() {}
    lab.close().await;
}

#[tokio::test]
async fn an_answer_from_another_network_is_dropped() {
    let mut lab = Lab::new().await;
    lab.searches.start().unwrap();
    let (mdns, _wsd) = lab.sockets().await;
    mdns.answer(&mdns_answer("far", "192.168.2.20"), "192.168.2.20:5353");
    mdns.answer(&mdns_answer("public", "203.0.113.9"), "203.0.113.9:5353");
    // What a socket receives is read in order.
    mdns.answer(&mdns_answer("near", "192.168.1.20"), "192.168.1.20:5353");
    let search = lab
        .searches
        .until(|search| named(search, "near").is_some())
        .await;
    assert_eq!(search.servers.len(), 1);
    lab.close().await;
}

#[tokio::test]
async fn one_search_runs_at_a_time() {
    let mut lab = Lab::new().await;
    lab.searches.start().unwrap();
    let (mdns, _wsd) = lab.sockets().await;
    mdns.answer(&mdns_answer("nas", "192.168.1.20"), "192.168.1.20:5353");
    lab.searches.until(|search| search.servers.len() == 1).await;
    let again = lab.searches.start().unwrap();
    assert_eq!(again.state, SearchState::Running);
    assert_eq!(again.servers.len(), 1);
    assert_eq!(lab.ledger(), (2, 2));
    assert!(lab.wires.try_recv().is_err());

    lab.clock.advance(SEARCH_LISTENS);
    assert_eq!(lab.done().await.servers.len(), 1);
    // The next one takes its place, with nothing found yet.
    let next = lab.searches.start().unwrap();
    assert_eq!(next.state, SearchState::Running);
    assert_eq!(next.servers, []);
    lab.sockets().await;
    assert_eq!(lab.ledger().1, 4);
    lab.close().await;
}

#[tokio::test]
async fn what_a_search_found_is_dropped_after_a_while() {
    let mut lab = Lab::new().await;
    lab.searches.start().unwrap();
    let (mdns, _wsd) = lab.sockets().await;
    mdns.answer(&mdns_answer("nas", "192.168.1.20"), "192.168.1.20:5353");
    lab.searches.until(|search| search.servers.len() == 1).await;
    lab.clock.advance(SEARCH_LISTENS);
    lab.done().await;
    lab.clock.advance(SEARCH_KEEPS - Duration::from_secs(1));
    assert_eq!(lab.searches.current().servers.len(), 1);
    lab.clock.advance(Duration::from_secs(1));
    assert_eq!(lab.searches.current(), ServerSearch::default());
    // Not merely hidden.
    lab.searches
        .until(|search| search.state == SearchState::Idle)
        .await;
    lab.close().await;
}

// Hands each request to the routed fetch with `at` as its address, since a
// test's server is on this host, and tells what became of it.
struct Nearby {
    at: SocketAddr,
    routed: RoutedMetadata,
    fetched: mpsc::UnboundedSender<(SocketAddr, Result<Vec<u8>, FetchRefused>)>,
}

#[async_trait::async_trait]
impl MetadataFetch for Nearby {
    async fn post(&self, request: &MetadataRequest) -> Result<Vec<u8>, FetchRefused> {
        let near = MetadataRequest {
            address: self.at,
            ..request.clone()
        };
        let answer = self.routed.post(&near).await;
        self.fetched
            .send((request.address, answer.clone()))
            .expect("the test listens");
        answer
    }
}

// Answers one request with `answer` and tells what was asked.
async fn serve(listener: tokio::net::TcpListener, answer: Vec<u8>) -> String {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut asked = Vec::new();
    while !String::from_utf8_lossy(&asked).contains("</soap:Envelope>") {
        assert_ne!(stream.read_buf(&mut asked).await.unwrap(), 0);
    }
    // One that is cut short may be hung up on.
    let _ = stream.write_all(&answer).await;
    String::from_utf8(asked).unwrap()
}

fn http(status: &str, header: &str, body: &[u8]) -> Vec<u8> {
    let mut answer = format!(
        "HTTP/1.1 {status}\r\n{header}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    answer.extend_from_slice(body);
    answer
}

// Runs a search whose one server answers its metadata request with `answer`:
// what was asked of it, what the search was given, and what it then shows.
async fn asked_for_metadata(
    db: &Database,
    answer: Vec<u8>,
) -> (String, Result<Vec<u8>, FetchRefused>, Option<FoundServer>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    let served = tokio::spawn(serve(listener, answer));
    let (fetched, mut told) = mpsc::unbounded_channel();
    let mut lab = Lab::over(db, None, |runtime| {
        Arc::new(Nearby {
            at,
            routed: RoutedMetadata::new(Arc::clone(runtime)),
            fetched,
        })
    })
    .await;
    lab.searches.start().unwrap();
    let (_mdns, mut wsd) = lab.sockets().await;
    let probe = wsd.asked().await;
    // The address it answers from is asked, not another it names.
    let answer = wsd_answer(
        &probe,
        "http://192.168.1.99:5357/other http://192.168.1.20:5357/desk/",
    );
    wsd.answer(&answer, "192.168.1.20:3702");
    let (address, answer) = told.recv().await.unwrap();
    assert_eq!(address, "192.168.1.20:5357".parse().unwrap());
    let named = answer.is_ok();
    lab.searches
        .until(|search| {
            search
                .servers
                .first()
                .is_some_and(|server| server.name.is_some() == named)
        })
        .await;
    lab.clock.advance(SEARCH_LISTENS);
    let server = lab.done().await.servers.into_iter().next();
    lab.close().await;
    let asked = served.await.unwrap();
    (asked, answer, server)
}

#[tokio::test]
async fn a_server_is_asked_its_name_where_it_answered_from() {
    let body = metadata("DESKTOP/Workgroup:HOME");
    let (asked, answer, server) = asked_for_metadata(&database(), http("200 OK", "", &body)).await;
    assert_eq!(answer, Ok(body));
    assert!(asked.starts_with("POST /desk/ HTTP/1.1\r\n"));
    let server = server.unwrap();
    assert_eq!(server.name.as_deref(), Some("DESKTOP"));
    assert_eq!(server.workgroup.as_deref(), Some("HOME"));
    assert_eq!(server.domain, None);
}

#[tokio::test]
async fn a_metadata_redirect_is_not_followed() {
    let elsewhere = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    elsewhere.set_nonblocking(true).unwrap();
    let header = format!(
        "Location: http://{}/desk/\r\n",
        elsewhere.local_addr().unwrap()
    );
    let (_, answer, server) =
        asked_for_metadata(&database(), http("307 Temporary Redirect", &header, b"")).await;
    assert_eq!(answer, Err(FetchRefused::BadAnswer));
    assert_eq!(server.unwrap().name, None);
    assert_eq!(
        elsewhere.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn a_metadata_answer_is_read_up_to_its_bound() {
    let (_, answer, _) =
        asked_for_metadata(&database(), http("200 OK", "", &vec![b' '; 64 * 1024 + 1])).await;
    assert_eq!(answer, Err(FetchRefused::TooLarge));
}

// The one proxy is down, and the server is not asked past it.
#[tokio::test]
async fn metadata_is_not_asked_for_past_the_saved_route() {
    let db = through_a_proxy(false);
    let runtime = ProxyRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    runtime.network.reload().await.unwrap();
    let request = some_request().await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let near = MetadataRequest {
        address: listener.local_addr().unwrap(),
        ..request
    };
    assert!(
        RoutedMetadata::new(Arc::clone(&runtime))
            .post(&near)
            .await
            .is_err()
    );
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    runtime.stop_all().await;
}

// A request as a search makes one.
async fn some_request() -> MetadataRequest {
    struct Keeps(mpsc::UnboundedSender<MetadataRequest>);
    #[async_trait::async_trait]
    impl MetadataFetch for Keeps {
        async fn post(&self, request: &MetadataRequest) -> Result<Vec<u8>, FetchRefused> {
            let _ = self.0.send(request.clone());
            Err(FetchRefused::Unreachable)
        }
    }
    let (kept, mut requests) = mpsc::unbounded_channel();
    let mut lab = Lab::over(&database(), None, |_| Arc::new(Keeps(kept))).await;
    lab.searches.start().unwrap();
    let (_mdns, mut wsd) = lab.sockets().await;
    let probe = wsd.asked().await;
    let answer = wsd_answer(&probe, "http://192.168.1.20:5357/desk/");
    wsd.answer(&answer, "192.168.1.20:3702");
    let request = requests.recv().await.unwrap();
    lab.close().await;
    request
}
