// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Evidence belongs to a single UDP socket and dies with it. Signalling
//! samples it without waiting on the resolver, DHT or a binding exchange.
use super::driver::Metrics;
use crate::{
    core::net::{
        DatagramSocket, Egress, HttpClients, PUBLIC_PROBE_V6, Resolved, Resolver, look_up,
    },
    dht::{Dht, INACTIVITY_TIMEOUT, Id20},
    session::external_ip::ExternalIps,
    tracker::{ListenPort, ToldPorts},
};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, VecDeque},
    net::{IpAddr, SocketAddr},
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::time::{Instant, timeout};
use weaver_webrtc::{sdp::Allowed, stun};

// Refresh the binding before a typical short UDP mapping times out. Do
// not keep advertising an unconfirmed address after three missed rounds.
const REFRESH: Duration = Duration::from_secs(20);
const STUN_TTL: Duration = Duration::from_secs(60);
const PROBE: Duration = Duration::from_secs(5);

struct Observation {
    id: Id20,
    network: IpAddr,
    address: Allowed,
    at: Instant,
}

struct Request {
    server: SocketAddr,
    tx: stun::Tx,
    expires: Instant,
}

#[derive(Default)]
struct Learned {
    votes: [VecDeque<Observation>; 2],
    pending: [Option<Request>; 2],
    stun: [Option<(Allowed, Instant)>; 2],
}

pub(crate) struct RouteAddresses {
    own: [Option<Allowed>; 2],
    mapped: Option<ListenPort>,
    forwarded: Option<u16>,
    swarm: Option<Arc<ExternalIps>>,
    learned: Mutex<Learned>,
}

fn public(addr: SocketAddr) -> Option<Allowed> {
    Allowed::check(addr, |_| true)
}

impl RouteAddresses {
    pub(crate) fn new(
        bound: SocketAddr,
        mapped: Option<ListenPort>,
        forwarded: Option<u16>,
        swarm: Option<Arc<ExternalIps>>,
        dht: Option<&Dht>,
        clients: Option<Arc<dyn HttpClients>>,
    ) -> Arc<Self> {
        // Never enumerate interfaces. Even a public bind address can be
        // the host side of a proxy. Only use the route's own egress.
        let own = [([192, 0, 2, 1], 9).into(), PUBLIC_PROBE_V6].map(|to| {
            let ip = match clients.as_ref().map(|route| route.egress(to)) {
                Some(Egress::From(ip)) => ip.to_canonical(),
                Some(_) => return None,
                None => bound.ip().to_canonical(),
            };
            if ip.is_ipv4() != to.is_ipv4()
                || (!bound.ip().is_unspecified() && bound.ip().to_canonical() != ip)
            {
                return None;
            }
            public(SocketAddr::new(ip, bound.port()))
        });
        let addresses = Arc::new(Self {
            own,
            mapped,
            forwarded,
            swarm,
            learned: Mutex::default(),
        });
        if let Some(dht) = dht {
            dht.observe_socket(&addresses);
        }
        addresses
    }

    pub(crate) fn reset(&self) {
        *self.learned.lock() = Learned::default();
    }

    pub(crate) fn source_counts(&self) -> [u64; 4] {
        self.snapshot().1
    }

    pub(crate) fn observed(&self, id: Id20, network: IpAddr, seen: SocketAddr) {
        let Some(address) = public(seen) else { return };
        if address.addr().is_ipv4() != network.is_ipv4()
            || public(SocketAddr::new(network, 1)).is_none()
        {
            return;
        }
        let mut learned = self.learned.lock();
        let votes = &mut learned.votes[usize::from(network.is_ipv6())];
        // At most one vote per node and per DHT search prefix (/24 or /64).
        // Keep a rolling sample, bounded even if every reply disagrees.
        votes.retain(|v| v.id != id && v.network != network);
        if votes.len() == 32 {
            votes.pop_front();
        }
        votes.push_back(Observation {
            id,
            network,
            address,
            at: Instant::now(),
        });
    }

    pub(crate) fn candidates(&self) -> Vec<Allowed> {
        self.snapshot().0
    }

    fn snapshot(&self) -> (Vec<Allowed>, [u64; 4]) {
        let now = Instant::now();
        let mut sources = [0; 4];
        let mut result = Vec::with_capacity(8);
        let mut add = |source: usize, address: Allowed| {
            if !result.contains(&address) {
                result.push(address);
                sources[source] += 1;
            }
        };
        for address in self.own.into_iter().flatten() {
            add(0, address);
        }
        if let Some(swarm) = &self.swarm {
            let mapped = self
                .mapped
                .as_ref()
                .map_or_else(ToldPorts::default, |ports| *ports.borrow());
            for ipv6 in [false, true] {
                if let Some(port) = mapped.of(ipv6).or(self.forwarded)
                    && let Some(ip) = swarm.of_family(ipv6)
                    && let Some(address) = public(SocketAddr::new(ip, port))
                {
                    add(1, address);
                }
            }
        }
        let learned = self.learned.lock();
        for votes in &learned.votes {
            let mut counts = HashMap::new();
            for vote in votes
                .iter()
                .rev()
                .take_while(|v| now.duration_since(v.at) < INACTIVITY_TIMEOUT)
            {
                let n = counts.entry(vote.address.addr()).or_insert(0);
                *n += 1;
                if *n == 3 {
                    add(2, vote.address);
                    break;
                }
            }
        }
        for &(address, at) in learned.stun.iter().flatten() {
            if now.duration_since(at) < STUN_TTL {
                add(3, address);
            }
        }
        (result, sources)
    }

    pub(super) fn receive(&self, from: SocketAddr, data: &[u8], metrics: &Metrics) -> bool {
        if !data.starts_with(&[1, 1]) {
            return false;
        }
        let from = SocketAddr::new(from.ip().to_canonical(), from.port());
        let index = usize::from(from.is_ipv6());
        let now = Instant::now();
        let mut learned = self.learned.lock();
        let Some(request) = &learned.pending[index] else {
            return false;
        };
        if request.server != from
            || now >= request.expires
            || stun::transaction(data) != Some(request.tx)
        {
            return false;
        }
        let tx = request.tx;
        learned.pending[index] = None;
        if let Some(address) = stun::binding_response(data, tx).and_then(public)
            && address.addr().is_ipv6() == from.is_ipv6()
        {
            learned.stun[index] = Some((address, now));
            metrics.stun.bindings.fetch_add(1, Relaxed);
        } else {
            metrics.stun.invalid_mappings.fetch_add(1, Relaxed);
        }
        true
    }

    /// False when the binding request could not be sent.
    async fn probe(
        &self,
        socket: &dyn DatagramSocket,
        server: SocketAddr,
        metrics: &Metrics,
    ) -> bool {
        let mut tx = [0; 12];
        if aws_lc_rs::rand::fill(&mut tx).is_err() {
            return true;
        }
        let index = usize::from(server.is_ipv6());
        self.learned.lock().pending[index] = Some(Request {
            server,
            tx,
            expires: Instant::now() + PROBE,
        });
        let packet = stun::binding_request(tx);
        if matches!(timeout(PROBE, socket.send_to(&packet, server)).await, Ok(Ok(n)) if n == packet.len())
        {
            metrics.sent(1, packet.len(), 0);
            metrics.stun.probes_sent.fetch_add(1, Relaxed);
            true
        } else {
            metrics.stun.send_failures.fetch_add(1, Relaxed);
            false
        }
    }

    // A request still pending when the next round starts got no answer.
    fn unanswered(&self, servers: &[Option<SocketAddr>; 2]) -> bool {
        let learned = self.learned.lock();
        learned
            .pending
            .iter()
            .flatten()
            .any(|request| servers.contains(&Some(request.server)))
    }

    /// The driver owns this future and cancels it with the socket. The
    /// operator may name a private STUN server. A route that only resolves
    /// at its exit cannot supply an IP and makes no STUN request.
    /// Each round probes the route's resolved STUN addresses, which keeps
    /// the NAT binding alive. A probe that fails, by its send or by having
    /// no answer at the next round, sends the route to its resolver for the
    /// next server of the list.
    pub(super) async fn run(
        &self,
        stun: &StunServer,
        socket: &dyn DatagramSocket,
        metrics: &Metrics,
    ) {
        if stun.names.is_empty() {
            return std::future::pending().await;
        }
        let mut last = None;
        loop {
            let next = Instant::now() + REFRESH;
            if let Some((lookup, servers)) = last.take() {
                if self.unanswered(&servers) {
                    stun.failed(lookup, metrics);
                } else {
                    stun.answered();
                }
            }
            let (lookup, servers) = stun.addresses(metrics).await;
            let mut sent = true;
            for server in servers.into_iter().flatten() {
                sent &= self.probe(socket, server, metrics).await;
            }
            if !sent {
                stun.failed(lookup, metrics);
            } else {
                last = Some((lookup, servers));
            }
            tokio::time::sleep_until(next).await;
        }
    }
}

/// The STUN servers of one route, in the operator's order. One is in use
/// at a time: it is resolved once through the route's own resolver and
/// shared by every socket of the route. The next takes its place only
/// when it fails to resolve or to answer, so no server learns the route's
/// address while another serves. A failed resolution is never kept.
pub(super) struct StunServer {
    resolver: Arc<dyn Resolver>,
    names: Vec<Box<str>>,
    resolving: tokio::sync::Mutex<()>,
    // The addresses, and which lookup gave them.
    resolved: Mutex<(u64, Option<[Option<SocketAddr>; 2]>)>,
    health: Mutex<Health>,
}

/// Where the route is in its STUN list, and whether the list as a whole
/// serves it.
#[derive(Default)]
struct Health {
    // The lookups that failed, which is how far down the list the route is.
    passed: usize,
    // A server answered since the current pass over the list began.
    answered: bool,
    // A whole pass ended with no server resolved or answering, and none
    // has answered since.
    down: bool,
}

#[derive(Debug, PartialEq)]
struct Advance {
    /// The server in use is now another entry of the list.
    moved: bool,
    /// This step ended a pass over the list in which no server resolved
    /// or answered.
    all_failed: bool,
}

impl Health {
    fn index(&self, len: usize) -> usize {
        self.passed % len
    }

    // The server in use failed; the next entry takes its place.
    fn advance(&mut self, len: usize) -> Advance {
        self.passed += 1;
        let mut all_failed = false;
        if self.index(len) == 0 {
            all_failed = !self.answered;
            self.down |= !self.answered;
            self.answered = false;
        }
        Advance {
            moved: len > 1,
            all_failed,
        }
    }

    /// True when this answer ends a stretch with no server serving.
    fn answered(&mut self) -> bool {
        self.answered = true;
        std::mem::take(&mut self.down)
    }
}

impl StunServer {
    /// `names` is `host:port` entries separated by commas.
    pub(super) fn new(resolver: Arc<dyn Resolver>, names: &str) -> Self {
        Self {
            resolver,
            names: names
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(Into::into)
                .collect(),
            resolving: Default::default(),
            resolved: Default::default(),
            health: Default::default(),
        }
    }

    fn name(&self) -> &str {
        &self.names[self.health.lock().index(self.names.len())]
    }

    fn advance(&self, metrics: &Metrics) {
        let old = self.name();
        let step = self.health.lock().advance(self.names.len());
        if step.moved {
            metrics.stun.server_changes.fetch_add(1, Relaxed);
            // A list that keeps failing moves on every step.
            weaver_log_throttle::info_throttled!(
                every = std::time::Duration::from_secs(60),
                old,
                new = self.name(),
                "STUN server in use changed"
            );
        }
        if step.all_failed {
            weaver_log_throttle::warn_throttled!(
                every = std::time::Duration::from_secs(60),
                servers = self.names.len(),
                "no STUN server of the list resolved or answered"
            );
        }
    }

    // A probe of the server in use was answered.
    fn answered(&self) {
        if self.health.lock().answered() {
            tracing::info!(server = self.name(), "STUN server answers again");
        }
    }

    /// The addresses, with the lookup that gave them.
    async fn addresses(&self, metrics: &Metrics) -> (u64, [Option<SocketAddr>; 2]) {
        let _one = self.resolving.lock().await;
        if let (lookup, Some(servers)) = *self.resolved.lock() {
            return (lookup, servers);
        }
        let servers = timeout(PROBE, resolve(&*self.resolver, self.name()))
            .await
            .unwrap_or_default();
        if servers.iter().all(Option::is_none) {
            metrics.stun.resolution_failures.fetch_add(1, Relaxed);
            self.advance(metrics);
            return (self.resolved.lock().0, servers);
        }
        let mut resolved = self.resolved.lock();
        *resolved = (resolved.0 + 1, Some(servers));
        (resolved.0, servers)
    }

    // The addresses of `lookup` failed a probe. Another socket may already
    // have had the name resolved again; then nothing is dropped, so the
    // sockets of a route share one lookup a round.
    fn failed(&self, lookup: u64, metrics: &Metrics) {
        let mut resolved = self.resolved.lock();
        if resolved.0 == lookup && resolved.1.take().is_some() {
            drop(resolved);
            self.advance(metrics);
        }
    }
}

async fn resolve(resolver: &dyn Resolver, server: &str) -> [Option<SocketAddr>; 2] {
    let mut targets = [None; 2];
    let mut choose = |addr: SocketAddr| {
        let ip = addr.ip().to_canonical();
        if addr.port() != 0 && !ip.is_unspecified() && !ip.is_multicast() {
            targets[usize::from(ip.is_ipv6())].get_or_insert(SocketAddr::new(ip, addr.port()));
        }
    };
    if let Ok(addr) = server.parse() {
        choose(addr);
    } else if let Some((host, port)) = server.rsplit_once(':')
        && let Ok(port @ 1..) = port.parse::<u16>()
        && !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        && let Ok(Resolved::Addresses(found)) = look_up(resolver, host, port).await
    {
        for addr in found {
            choose(addr);
        }
    }
    targets
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::net::{BoxFuture, ClientShape, HttpTarget};
    use crate::session::external_ip::Voter;
    use std::{
        io,
        task::{Context, Poll},
    };

    struct Route(Egress);
    impl HttpClients for Route {
        fn client(
            &self,
            _: Option<HttpTarget<'_>>,
            _: &ClientShape,
        ) -> anyhow::Result<reqwest::Client> {
            panic!("no HTTP request")
        }
        fn egress(&self, _: SocketAddr) -> Egress {
            self.0
        }
        fn i2p(&self) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
    }

    #[test]
    fn route_only_and_current_mapping_in_preference_order() {
        let public = "8.8.8.8:9000".parse().unwrap();
        for bound in [public, "0.0.0.0:9000".parse().unwrap()] {
            let proxied = RouteAddresses::new(
                bound,
                None,
                None,
                None,
                None,
                Some(Arc::new(Route(Egress::Proxied))),
            );
            assert!(proxied.candidates().is_empty());
        }
        let now = Instant::now();
        let ips = Arc::new(ExternalIps::new(now));
        ips.cast_vote("1.1.1.1".parse().unwrap(), Voter::Router, now);
        let (tx, rx) = tokio::sync::watch::channel(ToldPorts::both(Some(5000)));
        let route = RouteAddresses::new(
            "0.0.0.0:9000".parse().unwrap(),
            Some(rx),
            Some(8000),
            Some(ips),
            None,
            Some(Arc::new(Route(Egress::From(public.ip())))),
        );
        let found = || {
            route
                .candidates()
                .into_iter()
                .map(Allowed::addr)
                .collect::<Vec<_>>()
        };
        assert_eq!(found(), [public, ([1, 1, 1, 1], 5000).into()]);
        tx.send(ToldPorts::default()).unwrap();
        route.reset();
        assert_eq!(found(), [public, ([1, 1, 1, 1], 8000).into()]);
        assert_eq!(route.source_counts(), [1, 1, 0, 0]);
    }

    struct Network {
        sent: tokio::sync::mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
        lookups: std::sync::atomic::AtomicUsize,
    }
    impl Network {
        fn new() -> (
            Arc<Self>,
            tokio::sync::mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>,
        ) {
            let (sent, rx) = tokio::sync::mpsc::unbounded_channel();
            let lookups = Default::default();
            (Arc::new(Self { sent, lookups }), rx)
        }
    }
    impl Resolver for Network {
        fn resolve<'a>(&'a self, host: &'a str, port: u16) -> BoxFuture<'a, io::Result<Resolved>> {
            assert_eq!(port, 3478);
            self.lookups.fetch_add(1, Relaxed);
            let found = match host {
                "stun.invalid" => Ok(Resolved::Addresses(vec![([10, 0, 0, 1], port).into()])),
                "second.invalid" => Ok(Resolved::Addresses(vec![([10, 0, 0, 3], port).into()])),
                "gone.invalid" => Err(io::ErrorKind::NotFound.into()),
                other => panic!("unexpected STUN name {other}"),
            };
            Box::pin(async move { found })
        }
    }
    impl DatagramSocket for Network {
        fn bind_addr(&self) -> SocketAddr {
            ([10, 0, 0, 2], 9000).into()
        }
        fn recv_from<'a>(
            &'a self,
            _: &'a mut [u8],
        ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
            panic!("the driver reads")
        }
        fn send_to<'a>(
            &'a self,
            buf: &'a [u8],
            to: SocketAddr,
        ) -> BoxFuture<'a, io::Result<usize>> {
            Box::pin(async move {
                self.sent.send((buf.to_vec(), to)).unwrap();
                Ok(buf.len())
            })
        }
        fn poll_send_to(
            &self,
            _: &mut Context<'_>,
            _: &[u8],
            _: SocketAddr,
        ) -> Poll<io::Result<usize>> {
            unreachable!()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_stays_on_route_matches_source_and_expires() {
        let (io, mut rx) = Network::new();
        let metrics = Metrics::default();
        let route = RouteAddresses::new(io.bind_addr(), None, None, None, None, None);
        assert!(route.candidates().is_empty());
        let none = StunServer::new(io.clone(), "");
        assert!(futures::poll!(Box::pin(route.run(&none, &*io, &metrics))).is_pending());
        assert!(rx.is_empty());
        let stun = StunServer::new(io.clone(), "stun.invalid:3478");
        let mut gather = Box::pin(route.run(&stun, &*io, &metrics));
        let (mut packet, server) = tokio::select! {
            _ = &mut gather => unreachable!(),
            sent = rx.recv() => sent.unwrap(),
        };
        assert_eq!(server, ([10, 0, 0, 1], 3478).into());
        assert_eq!(packet.len(), 20);
        packet[..4].copy_from_slice(&[1, 1, 0, 12]);
        packet.extend([0, 1, 0, 8, 0, 1, 0, 80, 8, 8, 8, 8]);
        assert!(!route.receive(([10, 0, 0, 1], 3479).into(), &packet, &metrics));
        packet[8] ^= 1;
        assert!(!route.receive(server, &packet, &metrics));
        assert!(route.candidates().is_empty());
        packet[8] ^= 1;
        assert!(route.receive(server, &packet, &metrics));
        assert!(!route.receive(server, &packet, &metrics));
        assert_eq!(route.candidates()[0].addr(), ([8, 8, 8, 8], 80).into());
        assert_eq!(route.source_counts(), [0, 0, 0, 1]);
        assert_eq!(metrics.stun.probes_sent.load(Relaxed), 1);
        assert_eq!(metrics.stun.bindings.load(Relaxed), 1);
        tokio::time::advance(STUN_TTL).await;
        assert!(route.candidates().is_empty());
        assert_eq!(route.source_counts(), [0; 4]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_stun_name_resolves_once_until_a_probe_goes_unanswered() {
        let (io, mut rx) = Network::new();
        let metrics = Metrics::default();
        let route = RouteAddresses::new(io.bind_addr(), None, None, None, None, None);
        let stun = StunServer::new(io.clone(), "stun.invalid:3478");
        let mut gather = Box::pin(route.run(&stun, &*io, &metrics));
        for round in 0..6 {
            let (mut packet, server) = tokio::select! {
                _ = &mut gather => unreachable!(),
                sent = rx.recv() => sent.unwrap(),
            };
            assert_eq!(server, ([10, 0, 0, 1], 3478).into());
            // Round 2 has no answer, so round 3 asks the resolver again.
            let lookups = if round <= 2 { 1 } else { 2 };
            assert_eq!(io.lookups.load(Relaxed), lookups, "round {round}");
            if round != 2 {
                packet[..4].copy_from_slice(&[1, 1, 0, 12]);
                packet.extend([0, 1, 0, 8, 0, 1, 0, 80, 8, 8, 8, 8]);
                assert!(route.receive(server, &packet, &metrics));
            }
        }
        assert_eq!(metrics.stun.probes_sent.load(Relaxed), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn the_next_stun_server_serves_only_after_the_one_in_use_fails() {
        let (io, mut rx) = Network::new();
        let metrics = Metrics::default();
        let route = RouteAddresses::new(io.bind_addr(), None, None, None, None, None);
        let stun = StunServer::new(
            io.clone(),
            "gone.invalid:3478, stun.invalid:3478,second.invalid:3478",
        );
        let mut gather = Box::pin(route.run(&stun, &*io, &metrics));
        let (first, second): (SocketAddr, SocketAddr) =
            (([10, 0, 0, 1], 3478).into(), ([10, 0, 0, 3], 3478).into());
        // The first name does not resolve, so no round probes it. A server
        // that answers keeps serving. One that stops answering gives way to
        // the next, and the end of the list returns to its start.
        for (round, (expected, answered)) in [
            (first, true),
            (first, false),
            (second, true),
            (second, false),
            (first, true),
        ]
        .into_iter()
        .enumerate()
        {
            let (mut packet, server) = tokio::select! {
                _ = &mut gather => unreachable!(),
                sent = rx.recv() => sent.unwrap(),
            };
            assert_eq!(server, expected, "round {round}");
            if answered {
                packet[..4].copy_from_slice(&[1, 1, 0, 12]);
                packet.extend([0, 1, 0, 8, 0, 1, 0, 80, 8, 8, 8, 8]);
                assert!(route.receive(server, &packet, &metrics));
            }
        }
        assert_eq!(metrics.stun.probes_sent.load(Relaxed), 5);
        assert_eq!(metrics.stun.resolution_failures.load(Relaxed), 2);
    }

    #[test]
    fn every_failed_pass_is_reported_and_an_outage_recovers_once() {
        let moved = |all_failed| Advance {
            moved: true,
            all_failed,
        };
        let mut health = Health::default();
        // A server of the first pass answered, so its end is no outage.
        assert!(!health.answered());
        assert_eq!(health.advance(2), moved(false));
        assert_eq!(health.advance(2), moved(false));
        // Each whole pass with no answer is reported; the log throttle
        // bounds how often the lines are written.
        assert_eq!(health.advance(2), moved(false));
        assert_eq!(health.advance(2), moved(true));
        assert_eq!(health.advance(2), moved(false));
        assert_eq!(health.advance(2), moved(true));
        assert_eq!(health.index(2), 0);
        // The first answer after the outage recovers it, the next does not.
        assert!(health.answered());
        assert!(!health.answered());
        assert_eq!(health.advance(2), moved(false));
        assert_eq!(health.advance(2), moved(false));
        assert_eq!(health.advance(2), moved(false));
        assert_eq!(health.advance(2), moved(true));
        // A list of one never changes the server in use.
        let mut one = Health::default();
        assert_eq!(
            one.advance(1),
            Advance {
                moved: false,
                all_failed: true
            }
        );
        assert!(one.advance(1).all_failed);
    }
}
