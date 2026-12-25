// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::record::I2P;
use super::*;
use crate::{AddressSource, FamilyCaps, sim::Simulation};
use base64::Engine;
use frame::Block;
use std::{
    net::SocketAddr,
    time::{SystemTime, UNIX_EPOCH},
};
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType},
    record::{LocalAddress, LocalRouterInfo},
    router_store,
};
use zeroize::Zeroizing;

const ROUTE: RouteKey = RouteKey([7; 32]);

impl crate::tunnels::sealed::Authenticated for Link {}

/// A link that carries tunnel traffic itself, with no router driver.
impl crate::tunnels::Transport for Link {
    fn generation(&self) -> Generation {
        self.generation()
    }
    fn peer(&self) -> RouterHash {
        self.peer()
    }
    fn enqueue(
        &mut self,
        _: &impl Env,
        wire: Vec<u8>,
    ) -> std::result::Result<(), crate::tunnels::Error> {
        self.queue(&[Block::I2np(&wire)])
            .map_err(|_| crate::tunnels::Error::Full)
    }
    fn enqueue_shared(
        &mut self,
        env: &impl Env,
        wire: &Bytes,
    ) -> std::result::Result<(), crate::tunnels::Error> {
        self.enqueue(env, wire.to_vec())
    }
}

impl Tcp {
    /// With a worker pool of its own.
    pub(crate) async fn new(
        net: Arc<dyn RouterNet>,
        route: RouteKey,
        env: &impl Env,
        budget: Budget,
        limits: Limits,
        local: Bytes,
        key: X25519,
    ) -> Result<Self> {
        let workers = Arc::new(worker::Workers::new(budget.clone())?);
        Self::with_workers(net, route, env, (budget, workers), limits, local, key).await
    }

    /// Dials the router whose signed record is `remote`.
    pub(crate) async fn connect(
        &self,
        env: &impl Env,
        remote: Bytes,
        entropy: Entropy,
    ) -> Result<Link> {
        let remote =
            crate::directory::Verified::parse(remote, wall(env)?).map_err(|_| Error::Signature)?;
        self.connect_verified(env, &remote, entropy).await
    }

    /// Takes the next socket `listener` accepts.
    pub(crate) async fn accept_on(
        &self,
        env: &impl Env,
        listener: &dyn crate::Listener,
    ) -> Result<Accepted<'_>> {
        use crate::AcceptError;
        let (stream, addr) = self
            .shared
            .route
            .guard(async {
                listener.accept().await.map_err(|error| match error {
                    AcceptError::Final(error)
                    | AcceptError::Transient(error)
                    | AcceptError::Again(error) => Error::from(error),
                    AcceptError::Route(fault) => Error::Route(fault),
                })
            })
            .await?;
        self.admit_socket(env, stream, addr)
    }
}

impl Link {
    /// The next frame's blocks, or None when a pending write finished
    /// first.
    async fn progress<T>(
        &mut self,
        env: &impl Env,
        handle: impl FnOnce(frame::Blocks<'_>) -> T,
    ) -> Result<Option<T>> {
        Ok(self
            .progress_frame(env)
            .await?
            .map(|(body, _credit)| handle(body.blocks())))
    }

    /// The next frame's blocks. Nothing may be queued to write.
    pub(crate) async fn receive<T>(
        &mut self,
        env: &impl Env,
        handle: impl FnOnce(frame::Blocks<'_>) -> T,
    ) -> Result<T> {
        assert!(!self.writing());
        self.progress(env, handle).await?.ok_or(Error::Closed)
    }
}

fn identity(env: &mut impl Env, published: Option<SocketAddr>) -> (Bytes, X25519) {
    let mut random = Zeroizing::new([[0; 32]; 5]);
    for value in random.iter_mut() {
        env.fill(value)
    }
    let [secret, iv, seed, padding, enc] = &*random;
    let key = X25519::new(secret).unwrap();
    let public = I2P.encode(key.public_key().unwrap());
    let iv = I2P.encode(&iv[..16]);
    let host;
    let port;
    let mut options: Vec<(&[u8], &[u8])> = vec![];
    if let Some(addr) = published {
        host = addr.ip().to_string();
        port = addr.port().to_string();
        options.extend_from_slice(&[
            (b"host", host.as_bytes()),
            (b"i", iv.as_bytes()),
            (b"port", port.as_bytes()),
            (b"pq", b"4"),
        ]);
    } else {
        options.push((b"caps", b"4"));
    }
    options.extend_from_slice(&[(b"s", public.as_bytes()), (b"v", b"2")]);
    let mut buf = [0; ROUTER_INFO_MAX];
    let caps: &[u8] = if published.is_some() { b"LR" } else { b"HU" };
    let wire = LocalRouterInfo {
        published_ms: wall(env).unwrap(),
        encryption_key: &X25519::new(enc).unwrap().public_key().unwrap(),
        padding,
        addresses: &[LocalAddress {
            cost: 3,
            transport: b"NTCP2",
            options: &options,
        }],
        options: &[
            (b"caps", caps),
            (b"netId", b"77"),
            (b"router.version", b"0.9.71"),
        ],
    }
    .sign(seed, &mut buf)
    .unwrap();
    (Bytes::copy_from_slice(wire), key)
}

#[derive(Clone, Copy)]
pub(crate) struct Lab;
impl Env for Lab {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn wall(&self) -> SystemTime {
        SystemTime::now()
    }
    fn fill(&mut self, bytes: &mut [u8]) {
        // Match the server's SystemEnv on the tunnel packet hot path.
        getrandom::fill(bytes).unwrap()
    }
}

fn exchange(name: &'static str) {
    let (net, wire) = pipe::peer(name);
    let mut env = Lab;
    let (local, key) = identity(&mut env, None);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(check_peer(name, net, wire, local, key));
}

async fn check_peer(
    name: &'static str,
    net: Arc<dyn RouterNet>,
    wire: Vec<u8>,
    local: Bytes,
    key: X25519,
) {
    let mut env = Lab;
    let signed = record::signed(&wire, 77, wall(&env).unwrap()).unwrap();
    let peer = signed.hash();
    let endpoint = record::dial(&signed, 77, &net.capabilities().borrow()).unwrap();
    assert_eq!(endpoint.target.version, 4);
    let tcp = Tcp::new(
        net,
        ROUTE,
        &env,
        Budget::new(64).unwrap(),
        Limits::default(),
        local,
        key,
    )
    .await
    .unwrap();
    let random = Entropy::draw(&mut env);
    let mut link = tcp.connect(&env, wire.into(), random).await.unwrap();
    assert_eq!(link.peer(), peer);
    eprintln!("{name} authenticated SessionCreated with ML-KEM-768");
    let mut id = [0; 4];
    env.fill(&mut id);
    let request = router_store::lookup(
        peer,
        tcp.hash(),
        u32::from_be_bytes(id),
        wall(&env).unwrap() + 60_000,
    )
    .unwrap();
    link.queue(&[Block::I2np(&request)]).unwrap();
    link.flush(&env).await.unwrap();
    loop {
        let response = link
            .receive(&env, |blocks| {
                let mut info = None;
                for block in blocks {
                    match block {
                        Block::RouterInfo { record, .. } => info = Some(record),
                        Block::I2np(bytes) => {
                            let msg = Message::parse(Header::Short, bytes, 65535).unwrap();
                            eprintln!("{name} sent {:?}", msg.kind);
                            if msg.kind == MessageType::DatabaseStore {
                                return Some((true, bytes.to_vec()));
                            }
                        }
                        Block::Termination { reason, .. } => {
                            panic!("peer terminated with reason {reason:?}")
                        }
                        _ => {}
                    }
                }
                info.map(|record| (false, record.to_vec()))
            })
            .await
            .unwrap();
        let Some((compressed, bytes)) = response else {
            continue;
        };
        let now = wall(&env).unwrap();
        let verified = tcp
            .workers
            .run(link.generation(), 256 * 1024, move || {
                let mut out = [0; ROUTER_INFO_MAX];
                let ri = if compressed {
                    let msg = Message::parse(Header::Short, &bytes, 65535).unwrap();
                    assert!(msg.expiration_ms >= now);
                    router_store::decode(&msg, &mut out)
                        .unwrap()
                        .verify()
                        .unwrap()
                } else {
                    record::signed(&bytes, 77, now)?
                };
                assert_eq!(ri.options().get(b"netId"), Some(b"77".as_slice()));
                assert!(ri.published_ms() <= now);
                record::bind(&ri, &endpoint.target.static_key, Some(endpoint.addr.ip()))
            })
            .await
            .unwrap();
        assert_eq!(tcp.shared.route.take(verified).unwrap().unwrap(), peer);
        eprintln!(
            "{name} authenticated peer record, {} bytes sent, {} bytes accepted",
            tcp.sent_bytes(),
            tcp.accepted_bytes()
        );
        if compressed {
            break;
        }
    }
}

#[test]
#[ignore = "requires the isolated reference routers"]
fn private_i2pd() {
    exchange("i2pd")
}

#[test]
#[ignore = "requires the isolated reference routers"]
fn private_java() {
    exchange("java")
}

mod circuits;
mod relay;
pub(crate) mod torrent;

#[tokio::test]
async fn handshake_records_and_revocation() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let a = "10.0.0.1:1100".parse().unwrap();
    let b = "10.0.0.2:1200".parse().unwrap();
    let one = Arc::new(sim.router(
        a,
        ROUTE,
        FamilyCaps {
            udp_payload_max: None,
            inbound: None,
            ..Default::default()
        },
    ));
    let two = Arc::new(sim.router(
        b,
        ROUTE,
        FamilyCaps {
            udp_payload_max: None,
            inbound: Some((b, AddressSource::Configured)),
            ..Default::default()
        },
    ));
    let mut env = sim.env(749);
    let (local, key) = identity(&mut env, None);
    let budget = Budget::new(64).unwrap();
    let client = Tcp::new(
        one.clone(),
        ROUTE,
        &env,
        budget.clone(),
        Limits::default(),
        local,
        key,
    )
    .await
    .unwrap();
    assert_eq!(budget.used(Class::Links), 0);
    let (remote, key) = identity(&mut env, Some(b));
    let server = Tcp::new(
        two,
        ROUTE,
        &env,
        Budget::new(64).unwrap(),
        Limits::default(),
        remote.clone(),
        key,
    )
    .await
    .unwrap();
    let listener = server.listen().await.unwrap();
    let start = Entropy::draw(&mut env);
    let response = Entropy::draw(&mut env);
    let proof = crate::directory::Verified::parse(remote.clone(), wall(&env).unwrap()).unwrap();
    let dial = proof.for_dial();
    assert_eq!(proof.wire().as_ptr(), dial.wire().as_ptr());
    let (mut out, mut inbound) =
        tokio::try_join!(client.connect_verified(&env, &dial, start), async {
            server
                .accept_on(&env, listener.as_ref())
                .await?
                .establish(&env, response)
                .await
        })
        .unwrap();
    assert_eq!(out.peer(), server.hash());
    assert_eq!(inbound.peer(), client.hash());
    let used = server.shared.budget.used(Class::Links);
    let (confirmed, charge) = inbound.confirmed_record.take().unwrap();
    assert_eq!(confirmed.hash(), client.hash());
    let bytes = confirmed.wire().len() + 32;
    drop((confirmed, charge));
    assert_eq!(server.shared.budget.used(Class::Links), used - bytes);
    out.receive(&env, |mut blocks| {
        assert!(matches!(blocks.next(),Some(Block::RouterInfo{record,..}) if record == remote))
    })
    .await
    .unwrap();
    let base = budget.used(Class::Links);
    let framing = client.shared.metrics.framing().0;
    out.queue(&[Block::DateTime(1_800_000_000)]).unwrap();
    assert!(matches!(out.queue(&[]), Err(Error::Busy)));
    assert_eq!(client.shared.metrics.framing().0 - framing, 2 + 16);
    assert!(budget.used(Class::Links) > base);
    out.flush(&env).await.unwrap();
    assert_eq!(budget.used(Class::Links), base);
    inbound
        .receive(&env, |mut blocks| {
            assert!(matches!(
                blocks.next(),
                Some(Block::DateTime(1_800_000_000))
            ))
        })
        .await
        .unwrap();
    // Each peer has more to flush than the entire 16 KiB simulated pipe.
    // Neither can finish its write unless the other drains a partial frame.
    async fn exchange_large(link: &mut Link, env: &impl Env, tag: u8) {
        let data = vec![tag; 32 * 1024];
        link.queue(&[Block::I2np(&data)]).unwrap();
        loop {
            if link
                .progress(env, |mut blocks| {
                    let Some(Block::I2np(bytes)) = blocks.next() else {
                        panic!("missing frame")
                    };
                    assert_eq!(bytes.len(), data.len());
                    assert!(bytes.iter().all(|&byte| byte == (tag ^ 1)));
                })
                .await
                .unwrap()
                .is_some()
            {
                link.flush(env).await.unwrap();
                break;
            }
        }
    }
    tokio::join!(
        exchange_large(&mut out, &env, 0),
        exchange_large(&mut inbound, &env, 1)
    );
    assert_eq!(client.sent_bytes(), server.accepted_bytes());
    assert_eq!(server.sent_bytes(), client.accepted_bytes());
    assert_eq!(client.shared.metrics.tcp.count(), 1);
    let (err, ()) = tokio::join!(biased; out.receive(&env,|_|()), async {one.change(None)});
    assert!(matches!(err, Err(Error::Route(_))));
    assert!(matches!(out.queue(&[]), Err(Error::Route(_))));
    assert_eq!(client.shared.metrics.tcp.count(), 0);
    drop(out);
    assert_eq!(budget.used(Class::Links), 0);
    drop(client);
    assert_eq!(budget.used(Class::Links), 0);
}

/// TCP never repeats bytes; a copy can only come from the path. A copied
/// frame fails its length mask or its MAC, and is never delivered.
#[tokio::test]
async fn a_frame_copied_onto_the_stream_is_delivered_once_and_ends_the_link() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let a = "10.0.0.1:1100".parse().unwrap();
    let b = "10.0.0.2:1200".parse().unwrap();
    let one = Arc::new(sim.router(a, ROUTE, FamilyCaps::default()));
    let two = Arc::new(sim.router(
        b,
        ROUTE,
        FamilyCaps {
            inbound: Some((b, AddressSource::Configured)),
            ..Default::default()
        },
    ));
    let mut env = sim.env(751);
    let (local, key) = identity(&mut env, None);
    let (remote, server_key) = identity(&mut env, Some(b));
    let tcp = async |net, record, key| {
        Tcp::new(
            net,
            ROUTE,
            &env,
            Budget::new(64).unwrap(),
            Limits::default(),
            record,
            key,
        )
        .await
        .unwrap()
    };
    let client = tcp(one.clone(), local, key).await;
    let server = tcp(two, remote.clone(), server_key).await;
    let listener = server.listen().await.unwrap();
    let (start, response) = (Entropy::draw(&mut env), Entropy::draw(&mut env));
    let proof = crate::directory::Verified::parse(remote, wall(&env).unwrap()).unwrap();
    let dial = proof.for_dial();
    let (mut out, mut inbound) =
        tokio::try_join!(client.connect_verified(&env, &dial, start), async {
            server
                .accept_on(&env, listener.as_ref())
                .await?
                .establish(&env, response)
                .await
        })
        .unwrap();
    out.receive(&env, |_| ()).await.unwrap();
    one.duplicate_writes(1);
    out.queue(&[Block::DateTime(1_800_000_000)]).unwrap();
    out.flush(&env).await.unwrap();
    let mut delivered = 0;
    let mut count = |mut blocks: frame::Blocks<'_>| {
        assert!(matches!(
            blocks.next(),
            Some(Block::DateTime(1_800_000_000))
        ));
        delivered += 1;
    };
    inbound.receive(&env, &mut count).await.unwrap();
    // The copy reads as a frame of garbage length; the sender closing
    // proves nothing in it was ever delivered.
    drop(out);
    assert!(inbound.receive(&env, &mut count).await.is_err());
    assert_eq!(delivered, 1);
}

#[test]
fn admission_limits_and_full_clock_skew_window() {
    let budget = Budget::new(64).unwrap();
    let mut admission = Admission::default();
    let now = Instant::now();
    for _ in 0..PER_SECOND {
        admission.start(&budget, now).unwrap()
    }
    assert!(matches!(admission.start(&budget, now), Err(Error::Busy)));
    admission
        .start(&budget, now + Duration::from_secs(1))
        .unwrap();
    admission.remember(&budget, [1; 32], now).unwrap();
    assert!(matches!(
        admission.remember(&budget, [1; 32], now + Duration::from_secs(120)),
        Err(Error::Replay)
    ));
    assert!(matches!(
        admission.remember(&budget, [1; 32], now + WINDOW),
        Err(Error::Replay)
    ));
    admission
        .remember(&budget, [1; 32], now + 2 * WINDOW)
        .unwrap();
}

// The queues and replay sets are charged as they grow, and given back once
// their entries can no longer matter: a quiet transport holds none of it.
#[test]
fn admission_is_charged_as_it_grows_and_gives_it_back_when_quiet() {
    let budget = Budget::new(64).unwrap();
    let mut admission = Admission::default();
    let now = Instant::now();
    assert_eq!(admission.deadline(), None);
    for i in 0..PER_SECOND / 2 {
        admission.inbound(&budget, now).unwrap();
        admission.remember(&budget, [i as u8; 32], now).unwrap();
    }
    let held = budget.used(Class::Control);
    assert!(held > 0);
    assert_eq!(held, admission.bytes());
    // A second later the queues empty; the sets wait for their windows.
    let second = now + Duration::from_secs(1);
    assert_eq!(admission.deadline(), Some(second));
    admission.expire(&budget, second);
    assert_eq!(admission.deadline(), Some(now + WINDOW));
    assert!(budget.used(Class::Control) < held);
    assert_eq!(budget.used(Class::Control), admission.bytes());
    // The keys outlive one window, still refused as replays.
    admission.expire(&budget, now + WINDOW);
    assert!(matches!(
        admission.remember(&budget, [0; 32], now + WINDOW),
        Err(Error::Replay)
    ));
    let last = admission.deadline().unwrap();
    assert_eq!(last, now + 2 * WINDOW);
    admission.expire(&budget, last);
    assert_eq!(admission.deadline(), None);
    assert_eq!(budget.used(Class::Control), 0);
    // A set that would grow past the class is refused, not allocated.
    let full = budget
        .charge(Class::Control, budget.free(Class::Control))
        .unwrap();
    assert!(matches!(
        admission.remember(&budget, [9; 32], last),
        Err(Error::Busy)
    ));
    assert_eq!(admission.seen.capacity(), 0);
    drop(full);
}

#[tokio::test]
async fn stale_results_and_wrong_address_never_establish() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let mut env = sim.env(724);
    let a: SocketAddr = "10.0.0.1:1234".parse().unwrap();
    let b: SocketAddr = "10.0.0.2:1234".parse().unwrap();
    let caps = FamilyCaps {
        udp_payload_max: None,
        inbound: Some((a, AddressSource::Forwarded)),
        ..Default::default()
    };
    let net = Arc::new(sim.router(a, ROUTE, caps.clone()));
    let budget = Budget::new(64).unwrap();
    let (foreign, key) = identity(&mut env, Some(b));
    assert!(matches!(
        Tcp::new(
            net.clone(),
            ROUTE,
            &env,
            budget.clone(),
            Limits::default(),
            foreign,
            key
        )
        .await,
        Err(Error::Address)
    ));
    let (wire, key) = identity(&mut env, Some(a));
    let ri = record::signed(&wire, 77, wall(&env).unwrap()).unwrap();
    assert!(matches!(
        record::signed(&wire, 2, wall(&env).unwrap()),
        Err(Error::Network)
    ));
    assert!(record::signed(&wire, 77, wall(&env).unwrap() - 120_000).is_ok());
    assert!(matches!(
        record::signed(&wire, 77, wall(&env).unwrap() - 120_001),
        Err(Error::Date)
    ));
    assert!(matches!(
        record::bind(&ri, &key.public_key().unwrap(), Some(b.ip())),
        Err(Error::Address)
    ));
    assert!(matches!(
        record::bind(&ri, &[7; 32], None),
        Err(Error::Identity)
    ));
    let tcp = Tcp::new(
        net.clone(),
        ROUTE,
        &env,
        budget,
        Limits {
            links: 8,
            ..Limits::default()
        },
        wire,
        key,
    )
    .await
    .unwrap();
    let slots: Vec<_> = (0..8)
        .map(|_| tcp.admit(env.now(), false).unwrap())
        .collect();
    assert!(matches!(tcp.admit(env.now(), false), Err(Error::Busy)));
    drop(slots);
    let _slot = tcp.admit(env.now(), false).unwrap();
    let listener = tcp.listen().await.unwrap();
    let result = Routed {
        generation: tcp.shared.route.generation,
        value: 42,
    };
    let (accept, ()) = tokio::join!(biased; tcp.accept_on(&env, listener.as_ref()), async {net.change(None); net.change(Some((ROUTE,caps)));});
    assert!(matches!(accept, Err(Error::Route(_))));
    assert!(matches!(
        tcp.shared.route.take(result),
        Err(crate::RouteFault::Down)
    ));
}

#[tokio::test]
async fn link_pressure_cannot_take_control_or_lose_permits() {
    let budget = Budget::new(64).unwrap();
    let all = budget
        .charge(Class::Links, budget.limit(Class::Links))
        .unwrap();
    assert!(budget.charge(Class::Links, 1).is_err());
    let _control = budget.charge(Class::Control, 8192).unwrap();
    tokio::select! {
        biased;
        _ = budget.wait(Class::Links,100) => panic!("overcommit"),
        _ = std::future::ready(()) => (),
    }
    drop(all);
    let _again = budget
        .charge(Class::Links, budget.limit(Class::Links))
        .unwrap();
}

#[tokio::test]
async fn early_data_and_replayed_request_are_rejected_before_reply() {
    use tokio::io::AsyncWriteExt;
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let mut env = sim.env(29);
    let addr = "10.0.0.2:1200".parse().unwrap();
    let server = Arc::new(sim.router(
        addr,
        ROUTE,
        FamilyCaps {
            udp_payload_max: None,
            inbound: Some((addr, AddressSource::Forwarded)),
            ..Default::default()
        },
    ));
    let client = sim.router(
        "10.0.0.1:1000".parse().unwrap(),
        ROUTE,
        FamilyCaps {
            udp_payload_max: None,
            inbound: None,
            ..Default::default()
        },
    );
    let (wire, key) = identity(&mut env, Some(addr));
    let tcp = Tcp::new(
        server,
        ROUTE,
        &env,
        Budget::new(64).unwrap(),
        Limits::default(),
        wire,
        key,
    )
    .await
    .unwrap();
    let listener = tcp.listen().await.unwrap();
    let (_, mut first) = ntcp2::Initiator::start(
        tcp.incoming[0].unwrap(),
        &[71; 32],
        seconds(&env).unwrap(),
        &[3; 5],
        600,
    )
    .unwrap();
    first.push(4);
    for expected_replay in [false, true] {
        let mut stream = client.connect(addr).await.unwrap().value;
        stream.write_all(&first).await.unwrap();
        let entropy = Entropy::draw(&mut env);
        let result = tcp
            .accept_on(&env, listener.as_ref())
            .await
            .unwrap()
            .establish(&env, entropy)
            .await;
        if expected_replay {
            assert!(matches!(result, Err(Error::Replay)));
        } else {
            assert!(matches!(result, Err(Error::EarlyData)));
        }
        assert_eq!(tcp.sent_bytes(), 0);
    }
}

#[tokio::test]
async fn one_source_cannot_hold_every_inbound_handshake() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let mut env = sim.env(31);
    let addr = "10.0.0.2:1200".parse().unwrap();
    let server = Arc::new(sim.router(
        addr,
        ROUTE,
        FamilyCaps {
            udp_payload_max: None,
            inbound: Some((addr, AddressSource::Forwarded)),
            ..Default::default()
        },
    ));
    let client = |host: &str| {
        sim.router(
            host.parse().unwrap(),
            ROUTE,
            FamilyCaps {
                udp_payload_max: None,
                inbound: None,
                ..Default::default()
            },
        )
    };
    let (one, neighbour, third, elsewhere) = (
        client("10.0.0.1:1000"),
        client("10.0.0.3:1000"),
        client("10.0.0.4:1000"),
        client("10.0.9.1:1000"),
    );
    let (wire, key) = identity(&mut env, Some(addr));
    let tcp = Tcp::new(
        server,
        ROUTE,
        &env,
        Budget::new(64).unwrap(),
        Limits::default(),
        wire,
        key,
    )
    .await
    .unwrap();
    let listener = tcp.listen().await.unwrap();
    let mut open = Vec::new();
    let mut streams = Vec::new();
    for (net, admitted) in [
        (&one, true),
        (&one, true),
        (&one, false),
        (&neighbour, true),
        (&neighbour, true),
        // The /24 already holds four.
        (&third, false),
        (&elsewhere, true),
    ] {
        streams.push(net.connect(addr).await.unwrap().value);
        match tcp.accept_on(&env, listener.as_ref()).await {
            Ok(accepted) => {
                assert!(admitted);
                open.push(accepted);
            }
            Err(error) => {
                assert!(!admitted);
                assert!(matches!(error, Error::Busy));
            }
        }
    }
    // A finished handshake frees its source's place.
    open.remove(0);
    streams.push(one.connect(addr).await.unwrap().value);
    assert!(tcp.accept_on(&env, listener.as_ref()).await.is_ok());
}

#[tokio::test]
async fn a_transient_accept_failure_pauses_accepting_and_keeps_the_listener() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let mut env = sim.env(32);
    let addr = "10.0.0.2:1200".parse().unwrap();
    let server = Arc::new(sim.router(
        addr,
        ROUTE,
        FamilyCaps {
            udp_payload_max: None,
            inbound: Some((addr, AddressSource::Forwarded)),
            ..Default::default()
        },
    ));
    let (wire, key) = identity(&mut env, Some(addr));
    let tcp = Tcp::new(
        server,
        ROUTE,
        &env,
        Budget::new(64).unwrap(),
        Limits::default(),
        wire,
        key,
    )
    .await
    .unwrap();
    let now = env.now();
    assert_eq!(tcp.next_accept(now), now);
    // Each further failure doubles the pause, up to thirty seconds.
    for pause in [1, 2, 4, 8, 16, 30, 30] {
        tcp.accept_failed(now);
        assert_eq!(tcp.next_accept(now), now + Duration::from_secs(pause));
    }
    tcp.accept_succeeded();
    assert_eq!(tcp.next_accept(now), now);
    tcp.accept_failed(now);
    assert_eq!(tcp.next_accept(now), now + Duration::from_secs(1));
}
