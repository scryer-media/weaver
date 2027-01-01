// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A pool client of one loopback server, and routes a test opens, closes
// and fills, for tests here and in crates that post through the pool.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use weaver_tunnel::pipe::{NntpDirection, SocketClass};

use crate::client::{NntpClient, NntpClientConfig};
use crate::connection::{PipeliningCapability, ServerConfig};
use crate::pool::ServerPoolConfig;
use crate::route_dialer::{AddressPlanned, RouteDialer};

// Longer than any test runs: a script answers or closes, so no timeout
// decides a test.
pub const UNREACHED: Duration = Duration::from_secs(3600);

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

// A client of one plain server on `port`, dialled through `download`, and
// posting through `post` when one is given.
pub fn pool_client(
    port: u16,
    max_connections: usize,
    download: Arc<RouteDialer>,
    post: Option<Arc<RouteDialer>>,
) -> NntpClient {
    pool_client_with_login(port, max_connections, download, post, None)
}

// The same, logging in with `login` (username, password) when one is given.
pub fn pool_client_with_login(
    port: u16,
    max_connections: usize,
    download: Arc<RouteDialer>,
    post: Option<Arc<RouteDialer>>,
    login: Option<(String, String)>,
) -> NntpClient {
    pool_client_built(port, max_connections, download, post, login, true)
}

// A client of one plain server that may not be posted to.
pub fn pool_client_posting_not_allowed(port: u16, download: Arc<RouteDialer>) -> NntpClient {
    pool_client_built(port, 1, download, None, None, false)
}

fn pool_client_built(
    port: u16,
    max_connections: usize,
    download: Arc<RouteDialer>,
    post: Option<Arc<RouteDialer>>,
    login: Option<(String, String)>,
    posting_allowed: bool,
) -> NntpClient {
    let (username, password) = login.unzip();
    NntpClient::new(NntpClientConfig {
        servers: vec![ServerPoolConfig {
            server: ServerConfig {
                host: "127.0.0.1".into(),
                port,
                tls: false,
                username,
                password,
                pipelining: PipeliningCapability::Known(false),
                connect_timeout: UNREACHED,
                command_timeout: UNREACHED,
                ..ServerConfig::new(download)
            },
            max_connections,
            post_dialer: post,
            posting_allowed,
            ..ServerPoolConfig::default()
        }],
        max_idle_age: Duration::from_secs(30),
        max_retries_per_server: 1,
        soft_timeout: Duration::from_secs(15),
    })
}

// One plain loopback server of a pool `pool_client_of` builds.
pub struct FixtureServer {
    pub port: u16,
    pub stable_id: u32,
    pub max_connections: usize,
    pub download: Arc<RouteDialer>,
    pub post: Option<Arc<RouteDialer>>,
    pub posting_allowed: bool,
}

// A client of `servers`, in that order.
pub fn pool_client_of(servers: Vec<FixtureServer>) -> NntpClient {
    pool_client_of_logins(servers.into_iter().map(|server| (server, None)).collect())
}

// The same, each server logging in with its login (username, password) when
// one is given.
pub fn pool_client_of_logins(
    servers: Vec<(FixtureServer, Option<(String, String)>)>,
) -> NntpClient {
    NntpClient::new(NntpClientConfig {
        servers: servers
            .into_iter()
            .map(|(server, login)| (server, login.unzip()))
            .map(|(server, (username, password))| ServerPoolConfig {
                server: ServerConfig {
                    host: "127.0.0.1".into(),
                    port: server.port,
                    tls: false,
                    username,
                    password,
                    pipelining: PipeliningCapability::Known(false),
                    connect_timeout: UNREACHED,
                    command_timeout: UNREACHED,
                    ..ServerConfig::new(server.download)
                },
                stable_id: crate::transfer::StableServerId(server.stable_id),
                max_connections: server.max_connections,
                post_dialer: server.post,
                posting_allowed: server.posting_allowed,
                ..ServerPoolConfig::default()
            })
            .collect(),
        max_idle_age: Duration::from_secs(30),
        max_retries_per_server: 1,
        soft_timeout: Duration::from_secs(15),
    })
}

// A route that dials loopback `port` whatever port its target names, and
// counts its dials: a test tells routes apart by the port each reaches.
// While held, a dial waits before it reaches the port, until released.
pub struct PortRoute {
    leg: Arc<AddressPlanned>,
    port: u16,
    dials: AtomicUsize,
    gate: tokio::sync::watch::Sender<bool>,
    // Dials that have waited at the gate.
    waited: (Mutex<usize>, Condvar),
}

impl PortRoute {
    pub fn dials(&self) -> usize {
        self.dials.load(Ordering::SeqCst)
    }

    // Every dial from now on waits until `release_dials`.
    pub fn hold_dials(&self) {
        self.gate.send_replace(true);
    }

    pub fn release_dials(&self) {
        self.gate.send_replace(false);
    }

    // Block until `count` dials in all have waited at the gate.
    pub fn wait_dials_held(&self, count: usize) {
        let (lock, cond) = &self.waited;
        let mut waited = lock.lock().unwrap();
        while *waited < count {
            waited = cond.wait(waited).unwrap();
        }
    }
}

#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for PortRoute {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        Arc::clone(&self.leg).i2p()
    }
    async fn dial(
        &self,
        target: &weaver_tunnel::pipe::Target,
    ) -> std::result::Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        self.dials.fetch_add(1, Ordering::SeqCst);
        let mut gate = self.gate.subscribe();
        if *gate.borrow_and_update() {
            let (lock, cond) = &self.waited;
            *lock.lock().unwrap() += 1;
            cond.notify_all();
            let _ = gate.wait_for(|held| !held).await;
        }
        let mut target = target.clone();
        target.port = self.port;
        self.leg.dial(&target).await
    }
    async fn resolve(
        &self,
        host: &str,
    ) -> std::result::Result<weaver_tunnel::pipe::Resolution, weaver_tunnel::pipe::DialError> {
        self.leg.resolve(host).await
    }
    fn budget(&self) -> Duration {
        self.leg.budget()
    }
    fn describe(&self) -> String {
        format!("port {} {}", self.port, self.leg.describe())
    }
}

// A route to loopback `port`, on the runtime of the direct test route, and
// its counter.
pub fn port_route(port: u16) -> (Arc<RouteDialer>, Arc<PortRoute>) {
    let route = Arc::new(PortRoute {
        leg: AddressPlanned::loopback_for_tests("port route", UNREACHED),
        port,
        dials: AtomicUsize::new(0),
        gate: tokio::sync::watch::channel(false).0,
        waited: (Mutex::new(0), Condvar::new()),
    });
    let direct = RouteDialer::direct_for_tests();
    let dialer = Arc::new(RouteDialer {
        inner: route.clone(),
        plan: None,
        egress_controls: Arc::clone(&direct.egress_controls),
        runtime: direct.runtime.clone(),
        server: 1,
        direction: Default::default(),
    });
    (dialer, route)
}

// `dialer`'s route in a new dialer, as a rebuilt client holds a route that
// stays saved: the same route, its legs live.
pub fn same_route(dialer: &Arc<RouteDialer>) -> Arc<RouteDialer> {
    Arc::new(RouteDialer {
        inner: Arc::clone(&dialer.inner),
        plan: dialer.plan.clone(),
        egress_controls: Arc::clone(&dialer.egress_controls),
        runtime: dialer.runtime.clone(),
        server: dialer.server,
        direction: dialer.direction,
    })
}

// A divider that gives usenet no share of a tunnel: each take is refused,
// and the refusal presses.
pub struct NoShare;

impl weaver_tunnel::pipe::SocketDivider for NoShare {
    fn shares(&self, _: u64) -> [u64; weaver_tunnel::pipe::SIDES] {
        [0; weaver_tunnel::pipe::SIDES]
    }

    fn share_out(&self, _: u64, shares: &[u64], _: &[Option<u64>], _: &[u64]) -> Vec<u64> {
        shares.to_vec()
    }

    fn presses(&self, used: u64, given: u64) -> bool {
        used >= given
    }
}

pub fn full_tunnel() -> Arc<weaver_tunnel::pipe::SessionSockets> {
    const MTU: u16 = 1420;
    Arc::new(weaver_tunnel::pipe::SessionSockets::new(
        weaver_tunnel::pipe::SocketBudget {
            bytes: weaver_tunnel::pipe::overhead_bytes(MTU),
            reserve: 0,
            torrent_kept: 0,
            mtu: MTU,
        },
        Arc::new(NoShare),
    ))
}

// A route a test opens, closes and fills. Its legs take what `targets`
// says. While `full` it has no room: it names `freed` as the slot that
// rings, and refuses a dial with `freed` and the demand its own tunnel's
// refusal leaves. Otherwise it dials the loopback leg. It counts its dials
// and the times it is asked for room, and keeps the direction of each
// socket it is asked for.
pub struct ScriptedRoute {
    leg: Arc<AddressPlanned>,
    targets: tokio::sync::watch::Sender<Vec<u16>>,
    pub full: AtomicBool,
    pub freed: Arc<tokio::sync::Notify>,
    pub tunnel: Arc<weaver_tunnel::pipe::SessionSockets>,
    dials: AtomicUsize,
    rooms: AtomicUsize,
    directions: std::sync::Mutex<Vec<NntpDirection>>,
}

impl ScriptedRoute {
    fn note(&self, purpose: &weaver_tunnel::pipe::Purpose) {
        if let weaver_tunnel::pipe::Purpose::Nntp { direction, .. } = purpose {
            self.directions.lock().unwrap().push(*direction);
        }
    }

    pub fn dials(&self) -> usize {
        self.dials.load(Ordering::SeqCst)
    }

    pub fn rooms(&self) -> usize {
        self.rooms.load(Ordering::SeqCst)
    }

    pub fn directions(&self) -> Vec<NntpDirection> {
        self.directions.lock().unwrap().clone()
    }

    // Give the route's legs `targets`, as a leg cooling or coming back does.
    pub fn set_targets(&self, targets: Vec<u16>) {
        self.targets.send_replace(targets);
    }
}

#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for ScriptedRoute {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        Arc::clone(&self.leg).i2p()
    }
    fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
        Some(self.targets.subscribe())
    }
    fn room(
        &self,
        purpose: &weaver_tunnel::pipe::Purpose,
    ) -> std::result::Result<(), Vec<Arc<tokio::sync::Notify>>> {
        self.rooms.fetch_add(1, Ordering::SeqCst);
        self.note(purpose);
        if self.full.load(Ordering::SeqCst) {
            Err(vec![Arc::clone(&self.freed)])
        } else {
            Ok(())
        }
    }
    async fn dial(
        &self,
        target: &weaver_tunnel::pipe::Target,
    ) -> std::result::Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        self.dials.fetch_add(1, Ordering::SeqCst);
        self.note(&target.purpose);
        if !self.full.load(Ordering::SeqCst) {
            return self.leg.dial(target).await;
        }
        let refused = match self
            .tunnel
            .take(SocketClass::Nntp, weaver_tunnel::pipe::stream_bytes(None))
        {
            Err(refused) => refused,
            Ok(_) => panic!("a tunnel with no share hands out no socket"),
        };
        Err(weaver_tunnel::pipe::DialError::AtCapacity(
            weaver_tunnel::pipe::Capacity {
                waits: vec![Arc::clone(&self.freed)],
                demand: refused.demand.into_iter().collect(),
            },
        ))
    }
    async fn resolve(
        &self,
        host: &str,
    ) -> std::result::Result<weaver_tunnel::pipe::Resolution, weaver_tunnel::pipe::DialError> {
        self.leg.resolve(host).await
    }
    fn budget(&self) -> Duration {
        self.leg.budget()
    }
    fn describe(&self) -> String {
        format!("scripted {}", self.leg.describe())
    }
}

// A route with legs taking `targets`, and the script behind it.
pub fn scripted_route(
    runtime: &tokio::runtime::Runtime,
    targets: Vec<u16>,
) -> (Arc<RouteDialer>, Arc<ScriptedRoute>) {
    let scripted = Arc::new(ScriptedRoute {
        leg: AddressPlanned::loopback_for_tests("scripted route", UNREACHED),
        targets: tokio::sync::watch::channel(targets).0,
        full: AtomicBool::new(false),
        freed: Arc::new(tokio::sync::Notify::new()),
        tunnel: full_tunnel(),
        dials: AtomicUsize::new(0),
        rooms: AtomicUsize::new(0),
        directions: std::sync::Mutex::new(Vec::new()),
    });
    let dialer = Arc::new(RouteDialer {
        inner: scripted.clone(),
        plan: None,
        egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
        runtime: runtime.handle().clone(),
        server: 1,
        direction: Default::default(),
    });
    (dialer, scripted)
}
