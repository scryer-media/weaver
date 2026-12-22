// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    address::records::Keys, directory::Verified, driver::metrics::Discard, sim::SimEnv, tunnels,
};
use weaver_i2p_proto::{
    build::participate,
    noise::{ChaChaPoly, X25519},
    record::{LocalAddress, LocalRouterInfo},
};

const NOW: u32 = 1_800_000_000;
const MS: u64 = NOW as u64 * 1000;

struct Hop {
    record: Verified,
    key: X25519,
    request: Vec<u8>,
}

impl tunnels::sealed::Authenticated for Hop {}
impl tunnels::Transport for Hop {
    fn generation(&self) -> Generation {
        Generation(1)
    }
    fn peer(&self) -> RouterHash {
        self.record.hash()
    }
    fn enqueue(&mut self, _: &impl Env, data: Vec<u8>) -> std::result::Result<(), tunnels::Error> {
        self.request = data;
        Ok(())
    }
}

impl Hop {
    fn new(seed: u8) -> Self {
        Self::versioned(seed, b"0.9.71")
    }

    /// The same identity as `new(seed)`, publishing `version`.
    fn versioned(seed: u8, version: &[u8]) -> Self {
        Self::signed(seed, version, MS)
    }

    /// The same identity as `new(seed)`, its record published at
    /// `published_ms`.
    fn signed(seed: u8, version: &[u8], published_ms: u64) -> Self {
        let key = X25519::new(&[seed; 32]).unwrap();
        let ri = LocalRouterInfo {
            encryption_key: &key.public_key().unwrap(),
            padding: &[seed; 32],
            published_ms,
            addresses: &[LocalAddress {
                cost: 3,
                transport: b"NTCP2",
                options: &[
                    (b"host", b"192.0.2.8"),
                    (b"port", b"19777"),
                    (b"s", b"AAAA"),
                    (b"v", b"2"),
                ],
            }],
            options: &[
                (b"caps", b"XfR"),
                (b"netId", b"77"),
                (b"router.version", version),
            ],
        }
        .sign(&[seed; 32], &mut [0; crate::ROUTER_INFO_MAX])
        .map(Bytes::copy_from_slice)
        .unwrap();
        Self {
            record: Verified::parse(ri, MS).unwrap(),
            key,
            request: Vec::new(),
        }
    }

    fn establish(
        &mut self,
        pool: &mut Pool,
        env: &mut SimEnv,
        owner: Owner,
        via: Option<TunnelId>,
    ) -> TunnelId {
        let now = crate::tcp::wall(env).unwrap();
        let record = Verified::parse(self.record.wire().clone(), now).unwrap();
        let id = pool.build(env, owner, &[&record], via, self).unwrap();
        let request = Message::parse(Header::Short, &self.request, 4096).unwrap();
        let result = participate::Request::open(&request, record.hash(), &self.key, now)
            .unwrap()
            .respond(weaver_i2p_proto::build::Code::Agree, &[11; 199], now)
            .unwrap();
        let reply = Message {
            kind: result.kind,
            id: result.id,
            expiration_ms: now + 60_000,
            payload: &result.payload,
        };
        assert!(pool.finish(env, self, via, &reply).unwrap() == id);
        id
    }

    fn store(&self) -> Vec<u8> {
        // Single stored DEFLATE block in a gzip member.
        let wire = self.record.wire();
        let len = wire.len() as u16;
        let mut gzip = vec![31, 139, 8, 0, 0, 0, 0, 0, 0, 255, 1];
        gzip.extend(len.to_le_bytes());
        gzip.extend((!len).to_le_bytes());
        gzip.extend_from_slice(wire);
        let mut crc = u32::MAX;
        for &byte in wire {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ if crc & 1 == 0 { 0 } else { 0xedb88320 };
            }
        }
        gzip.extend((!crc).to_le_bytes());
        gzip.extend(u32::from(len).to_le_bytes());
        let mut payload = self.record.hash().as_bytes().to_vec();
        payload.extend([0; 5]);
        payload.extend((gzip.len() as u16).to_be_bytes());
        payload.extend(gzip);
        payload
    }
}

struct Fixture {
    _caps: watch::Sender<Capabilities>,
    _running: watch::Sender<()>,
    _address: AddressHandle,
    addr: Transport,
    sim: Simulation,
    env: SimEnv,
    pool: Pool,
    dir: Directory,
    inbound: TunnelId,
    outbound: TunnelId,
}

fn message(kind: MessageType, payload: &[u8]) -> Message<'_> {
    Message {
        kind,
        payload,
        id: 65,
        expiration_ms: MS + 60_000,
    }
}

impl Fixture {
    async fn new() -> Self {
        let budget = Budget::new(64).unwrap();
        let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(u64::from(NOW)));
        let mut env = sim.env(71);
        let generation = Generation(1);
        let (_caps, caps) = watch::channel(Capabilities {
            generation,
            route: Some(RouteKey([3; 32])),
            ipv4: None,
            ipv6: None,
        });
        let (_running, running) = watch::channel(());
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        let (router, mut requests) =
            Requests::bind(budget.clone(), caps, generation, 2, workers, running).unwrap();
        let shape = Shape {
            quantity: 3,
            length: 1,
            variance: 0,
        };
        let mut opening = Box::pin(router.open_address(Options {
            inbound: shape,
            outbound: shape,
        }));
        assert!(
            opening
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let mut addr = requests.next(sim.env(128)).await.unwrap();
        let mut pool = Pool::new(RouterHash::new([1; 32]), generation, budget.clone(), 8).unwrap();
        let control = budget.clone();
        let mut dir = Directory::new(budget).unwrap();
        for n in 8..11 {
            dir.direct(Hop::new(n).record).unwrap();
        }
        let mut hop = Hop::new(32);
        let owner = addr.owner();
        let inbound = hop.establish(&mut pool, &mut env, owner, None);
        let outbound = hop.establish(&mut pool, &mut env, owner, Some(inbound));
        assert!(addr.attach(&pool, &env, &[outbound], &[inbound]).is_err());
        assert_eq!(addr.offer.bytes(), 0);
        let before = control.used(Class::Control);
        addr.attach(&pool, &env, &[inbound], &[outbound]).unwrap();
        // The offer and the path lists are charged as they are published.
        let grants = addr.port.outbound.borrow().grants.len();
        let held = pump::offer_bytes(1, grants) + 2 * size_of::<TunnelId>();
        assert_eq!(addr.offer.bytes(), held);
        assert_eq!(control.used(Class::Control), before + held);
        let first = addr.next(&pool, &mut dir, &mut env).await.unwrap();
        assert!(matches!(first.delivery, Delivery::Router(_)));
        assert_eq!(addr.published.as_ref().unwrap().tokens.len(), PARALLEL);
        let token = addr.published.as_ref().unwrap().tokens[1].0;
        let mut ack = [0; 12];
        ack[..4].copy_from_slice(&token.to_be_bytes());
        assert!(
            addr.receive(
                &env,
                Owner::Router,
                inbound,
                message(MessageType::DeliveryStatus, &ack)
            )
            .is_err()
        );
        addr.receive(
            &env,
            owner,
            inbound,
            message(MessageType::DeliveryStatus, &ack),
        )
        .unwrap();
        assert!(addr.try_next(&pool, &mut dir, &mut env).unwrap().is_none());
        assert!(addr.is_published());
        // The tests below start from a destination whose first publication
        // and its verification are behind it; those have their own tests.
        assert!(addr.verify.is_some());
        addr.verify = None;
        addr.last_publish = None;
        let _address = tokio::select! {
            result=&mut opening=>result.unwrap(),
            _=addr.closed()=>panic!("unexpected closure"),
        };
        Self {
            _caps,
            _running,
            _address,
            addr,
            sim,
            env,
            pool,
            dir,
            inbound,
            outbound,
        }
    }

    fn next(&mut self) -> Option<Outgoing> {
        self.addr
            .try_next(&self.pool, &mut self.dir, &mut self.env)
            .unwrap()
    }

    fn launch(&mut self, target: DestHash) -> Vec<[u8; 8]> {
        self.addr.queued = Some(Out::Lookup(target));
        let mut seen = HashSet::new();
        for _ in 0..PARALLEL {
            let packet = self.next().unwrap();
            let Delivery::Router(router) = packet.delivery else {
                panic!()
            };
            assert!(seen.insert(router));
            assert!(packet.via == self.outbound);
            assert_eq!(
                Message::parse(Header::Standard, &packet.wire, 8192)
                    .unwrap()
                    .kind,
                MessageType::Garlic
            );
        }
        self.addr.batches[&target].tags.clone()
    }

    fn answer(&mut self, tag: [u8; 8], reply: Message<'_>) -> Result<()> {
        let key = *self.addr.lookups[&tag].key.as_deref().unwrap();
        self.sealed(&key, tag, reply)
    }

    /// Answer a RouterInfo probe as a floodfill does, under its reply key.
    fn probe_answer(&mut self, hash: RouterHash, reply: Message<'_>) -> Result<()> {
        let (key, tag) = self.addr.resolver.secret(hash);
        self.sealed(&key, tag, reply)
    }

    fn sealed(&mut self, key: &[u8; 32], tag: [u8; 8], reply: Message<'_>) -> Result<()> {
        self.sealed_via(self.inbound, key, tag, reply)
    }

    fn sealed_via(
        &mut self,
        inbound: TunnelId,
        key: &[u8; 32],
        tag: [u8; 8],
        reply: Message<'_>,
    ) -> Result<()> {
        let wire = reply.encode(Header::Short, 8192).unwrap();
        let mut data = vec![11];
        data.extend(((wire.len() + 1) as u16).to_be_bytes());
        data.push(0);
        data.extend(wire);
        ChaChaPoly::new(key)
            .unwrap()
            .seal([0; 12], &tag, &mut data)
            .unwrap();
        let mut body = ((8 + data.len()) as u32).to_be_bytes().to_vec();
        body.extend(tag);
        body.extend(data);
        self.addr.receive(
            &self.env,
            self.addr.owner(),
            inbound,
            message(MessageType::Garlic, &body),
        )
    }

    async fn verified(&mut self) {
        // Other work may be ready first; wait for the verification itself.
        poll_fn(|cx| {
            let _ = self.addr.poll_ready(cx);
            if self.addr.resolver.ready.is_some() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        self.addr.complete(&self.env).unwrap();
    }
}

#[tokio::test]
async fn referrals_require_the_selected_source_tunnel_and_owner_and_stay_private() {
    let mut f = Fixture::new().await;
    let counts = f.addr.counts.lease_sets();
    assert_eq!((counts.publishes_sent, counts.publishes_confirmed), (1, 1));
    let target = DestHash::new([67; 32]);
    let tags = f.launch(target);
    assert_eq!(f.addr.counts.lease_sets().queries_sent, PARALLEL as u64);
    let source = f.addr.lookups[&tags[0]].router;
    let referred = Hop::new(63);
    let hash = referred.record.hash();
    let mut hints = target.as_bytes().to_vec();
    hints.push(1);
    hints.extend(hash.as_bytes());
    hints.extend(source.as_bytes());
    let mut bad = hints.clone();
    *bad.last_mut().unwrap() ^= 1;
    assert!(
        f.answer(tags[0], message(MessageType::DatabaseSearchReply, &bad))
            .is_err()
    );
    f.answer(tags[0], message(MessageType::DatabaseSearchReply, &hints))
        .unwrap();
    assert_eq!(f.addr.lookups.len(), 2);
    let probe = f.next().unwrap();
    assert!(matches!(probe.delivery, Delivery::Router(h) if h==source));
    assert!(probe.via == f.outbound);
    // The lookup is sealed to the floodfill: the tunnels never see the
    // record sought.
    let outbound = Message::parse(Header::Standard, &probe.wire, 1024).unwrap();
    assert_eq!(outbound.kind, MessageType::Garlic);
    assert!(!probe.wire.windows(32).any(|w| w == hash.as_bytes()));
    let body = referred.store();
    let msg = message(MessageType::DatabaseStore, &body);
    let owner = f.addr.owner();
    // A plaintext store confirms nothing, even on the right path.
    assert!(f.addr.receive(&f.env, owner, f.inbound, msg).is_err());
    assert!(f.addr.resolver.ready.is_none());
    let (key, tag) = f.addr.resolver.secret(hash);
    let wire = msg.encode(Header::Short, 8192).unwrap();
    let mut data = vec![11];
    data.extend(((wire.len() + 1) as u16).to_be_bytes());
    data.push(0);
    data.extend(wire);
    ChaChaPoly::new(&key)
        .unwrap()
        .seal([0; 12], &tag, &mut data)
        .unwrap();
    let mut body = ((8 + data.len()) as u32).to_be_bytes().to_vec();
    body.extend(tag);
    body.extend(data);
    let garlic = message(MessageType::Garlic, &body);
    assert!(
        f.addr
            .receive(&f.env, Owner::Router, f.inbound, garlic)
            .is_err()
    );
    assert!(f.addr.receive(&f.env, owner, f.outbound, garlic).is_err());
    f.addr.receive(&f.env, owner, f.inbound, garlic).unwrap();
    assert!(f.addr.receive(&f.env, owner, f.inbound, garlic).is_err());
    f.verified().await;
    assert!(f.addr.resolver.key(&f.dir, hash, MS).is_some());
    assert!(!f.dir.contains(&hash));
    assert!(Resolver::default().key(&f.dir, hash, MS).is_none());

    for tag in &tags[1..] {
        let mut negative = target.as_bytes().to_vec();
        negative.push(0);
        negative.extend(f.addr.lookups[tag].router.as_bytes());
        f.answer(*tag, message(MessageType::DatabaseSearchReply, &negative))
            .unwrap();
    }
    // A malformed reply counts as nothing; a referral is a not-found too.
    assert_eq!(f.addr.counts.lease_sets().not_found, 3);
    // The referred floodfill, whose record is held, takes a freed place.
    assert!(matches!(f.next().unwrap().delivery,Delivery::Router(next) if next==hash));
    assert!(f.next().is_none());
}

fn signed_lease(env: &mut SimEnv) -> (DestHash, Vec<u8>) {
    let keys = Keys::generate(env).unwrap();
    let lease = keys
        .sign(
            &[Lease {
                gateway: RouterHash::new([99; 32]),
                tunnel: 9,
                expires: NOW + 600,
            }],
            NOW,
        )
        .unwrap();
    let wire = lease::store(&lease, None, 90, MS + 60_000).unwrap();
    (keys.hash, wire)
}

#[tokio::test]
async fn invalid_signature_does_not_cancel_a_valid_sibling() {
    let mut f = Fixture::new().await;
    let (target, wire) = signed_lease(&mut f.env);
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    let tags = f.launch(target);
    let mut invalid = store.payload.to_vec();
    *invalid.last_mut().unwrap() ^= 1;
    f.answer(tags[0], message(MessageType::DatabaseStore, &invalid))
        .unwrap();
    f.verified().await;
    assert_eq!(f.addr.batches[&target].tags.len(), 2);
    f.answer(tags[1], store).unwrap();
    f.verified().await;
    let counts = f.addr.counts.lease_sets();
    assert_eq!((counts.invalid, counts.found), (1, 1));
    assert!(f.addr.lookups.is_empty() && f.addr.batches.is_empty());
    assert!(f.addr.lookup_deadlines.is_empty());
}

#[tokio::test]
async fn a_refused_probe_retries_once_without_holding_worker_capacity() {
    for recover in [true, false] {
        let mut f = Fixture::new().await;
        let source = f.dir.iter().next().unwrap().hash();
        let peer = Hop::new(68);
        let hash = peer.record.hash();
        let body = peer.store();
        let answer = message(MessageType::DatabaseStore, &body);
        f.addr.resolver.suggest(source, hash, f.env.now() + ATTEMPT);
        let class = Class::Control;
        let budget = &f.addr.budget;
        let mut pressure = Some(
            budget
                .charge(class, budget.limit(class) - budget.used(class))
                .unwrap(),
        );
        for attempt in 0..2 {
            let packet = f.next().unwrap();
            assert!(matches!(packet.delivery, Delivery::Router(h) if h == source));
            f.probe_answer(hash, answer).unwrap();
            f.verified().await;
            assert!(!packet.current(&f.addr, f.env.now()));
            assert!(f.next().is_none());
            if attempt == 0 {
                assert_eq!(f.addr.resolver.deadline(), Some(f.env.now() + RETRY));
                if recover {
                    drop(pressure.take());
                }
                f.sim.advance(RETRY);
                f.addr.expire(f.env.now()).unwrap();
            }
        }
        assert!(f.addr.resolver.deadline().is_none());
        assert_eq!(f.addr.resolver.key(&f.dir, hash, MS).is_some(), recover);
        assert!(!f.dir.contains(&hash));
    }
}

#[tokio::test]
async fn lease_validation_releases_its_slot_under_control_pressure() {
    let mut f = Fixture::new().await;
    let (target, wire) = signed_lease(&mut f.env);
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    let tags = f.launch(target);
    let budget = &f.addr.budget;
    let class = Class::Control;
    let pressure = budget
        .charge(class, budget.limit(class) - budget.used(class))
        .unwrap();
    let before = budget.used(Class::Directory);
    f.answer(tags[0], store).unwrap();
    f.verified().await;
    // The query it answered is over; its tag alone is still held.
    assert_eq!(
        f.addr.budget.used(Class::Directory),
        before + f.addr.spent.bytes()
    );
    assert_eq!(f.addr.batches[&target].tags, tags[1..]);
    drop(pressure);
    f.answer(tags[1], store).unwrap();
    f.verified().await;
    assert!(f.addr.lookups.is_empty() && f.addr.batches.is_empty());
}

#[tokio::test]
async fn probes_are_bounded_and_late_verification_cannot_install_a_record() {
    let mut f = Fixture::new().await;
    let source = f.dir.iter().next().unwrap().hash();
    let hop = Hop::new(68);
    let hash = hop.record.hash();
    let until = f.env.now() + ATTEMPT;
    f.addr.resolver.suggest(source, hash, until);
    for n in 50..90 {
        f.addr
            .resolver
            .suggest(source, RouterHash::new([n; 32]), until);
    }
    let mut packets = 0;
    while f.next().is_some() {
        packets += 1;
    }
    assert_eq!(packets, 8);
    let body = hop.store();
    f.probe_answer(hash, message(MessageType::DatabaseStore, &body))
        .unwrap();
    poll_fn(|cx| f.addr.poll_ready(cx)).await;
    assert!(f.addr.resolver.ready.is_some());
    f.sim.advance(ATTEMPT);
    f.addr.expire(f.env.now()).unwrap();
    f.addr.complete(&f.env).unwrap();
    assert!(f.addr.resolver.key(&f.dir, hash, MS).is_none());
}

#[tokio::test]
async fn full_packet_queues_allow_replacement_and_only_the_latest_publication() {
    let mut f = Fixture::new().await;
    let owner = f.addr.owner();
    let first = Hop::new(33).establish(&mut f.pool, &mut f.env, owner, None);
    let last = Hop::new(34).establish(&mut f.pool, &mut f.env, owner, None);
    f.addr
        .attach(&f.pool, &f.env, &[first], &[f.outbound])
        .unwrap();
    poll_fn(|cx| f.addr.poll_ready(cx)).await;
    assert!(matches!(f.addr.queued, Some(Out::Store(_, Some(_)))));

    // Hold the signed result in the transport and fill both packet queues.
    let mut pending = Vec::new();
    for i in 0..PENDING {
        let (reply, rx) = oneshot::channel();
        let (waiting, gone) = oneshot::channel::<()>();
        f._address
            .tx
            .try_send(Command::Connect {
                peer: DestHash::new([i as u8; 32]),
                port: 1,
                caller: weaver_i2p_proto::session::Caller::SHARED,
                first: bytes::Bytes::new(),
                reply,
                gone,
            })
            .unwrap();
        pending.push((rx, waiting));
    }
    poll_fn(|cx| {
        assert!(f.addr.poll_pump(cx).is_pending());
        if f.addr.port.out.len() == PENDING {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    let fill = |port: &Port| {
        while port.input.capacity() > 0 {
            port.input
                .try_send(Input::Lookup(port.owner, Err(Error::Unreachable)))
                .unwrap();
        }
    };
    fill(&f.addr.port);
    // Paths cannot drain output until attach succeeds.
    f.addr
        .attach(&f.pool, &f.env, &[f.inbound], &[f.outbound])
        .unwrap();
    f.addr
        .attach(&f.pool, &f.env, &[last], &[f.outbound])
        .unwrap();
    assert!(!f.addr.is_published());
    assert!(f.next().is_none());
    assert!(f.addr.published.is_none());
    for _ in 0..PENDING {
        assert!(matches!(f.addr.port.out.try_recv(), Ok(Out::Lookup(_))));
    }
    drop(pending);
    f.addr.next(&f.pool, &mut f.dir, &mut f.env).await.unwrap();
    let publication = f.addr.published.as_ref().unwrap();
    let Out::Store(revision, Some(wire)) = &publication.attempt.item else {
        panic!()
    };
    assert_eq!(*revision, f.addr.port.revision());
    let record = lease::LeaseSet::parse(wire).unwrap().verify(NOW).unwrap();
    let gateway = f.pool.gateway(last, owner, f.env.now()).unwrap();
    assert_eq!(
        record.leases().next().unwrap().tunnel,
        gateway.tunnel.get().get()
    );
    let mut ack = [0; 12];
    ack[..4].copy_from_slice(&publication.tokens[0].0.to_be_bytes());
    fill(&f.addr.port);
    f.addr
        .receive(
            &f.env,
            owner,
            last,
            message(MessageType::DeliveryStatus, &ack),
        )
        .unwrap();
    assert!(f.addr.is_published());
}

#[tokio::test]
async fn replaced_inbound_delivers_only_for_its_owner_until_expiry_or_close() {
    for close in [false, true] {
        let mut f = Fixture::new().await;
        let owner = f.addr.owner();
        let old = f.inbound;
        let (_, end, _) = f.pool.details(old, owner, true, f.env.now()).unwrap();
        f.sim.advance(end - f.env.now() - Duration::from_secs(90));
        let next = Hop::new(33).establish(&mut f.pool, &mut f.env, owner, None);
        assert!(!f.addr.drain_inbound(&f.pool, f.outbound, f.env.now()));
        assert!(f.addr.drain_inbound(&f.pool, old, f.env.now()));
        f.addr
            .attach(&f.pool, &f.env, &[next], &[f.outbound])
            .unwrap();
        assert!(f.addr.inbound == [next]);
        let packet = |kind| Message {
            expiration_ms: MS + 630_000,
            ..message(kind, &[0, 0, 0, 8, 1, 1, 1, 1, 1, 1, 1, 1])
        };
        let garlic = packet(MessageType::Garlic);
        let reason = |f: &mut Fixture, owner, msg| {
            f.addr
                .receive_packet(&f.env, owner, old, msg, None, None)
                .err()
                .map(|d| d.reason)
        };
        assert_eq!(
            reason(&mut f, Owner::Router, garlic),
            Some(Discard::NotForUs)
        );
        assert_eq!(
            reason(&mut f, owner, packet(MessageType::DeliveryStatus)),
            Some(Discard::EndedTunnel)
        );
        f.sim.advance(Duration::from_secs(89));
        f.addr.receive(&f.env, owner, old, garlic).unwrap();
        if close {
            f.addr.close_draining(&mut f.pool, f.env.now());
        } else {
            f.sim.advance(Duration::from_secs(1));
            f.pool.expire(f.env.now());
        }
        assert_eq!(reason(&mut f, owner, garlic), Some(Discard::EndedTunnel));
        assert!(f.pool.details(old, owner, true, f.env.now()).is_err());
        assert!(f.pool.details(next, owner, true, f.env.now()).is_ok());
    }
}

#[tokio::test]
async fn publication_retries_new_peers_and_rejects_late_acknowledgements() {
    let mut f = Fixture::new().await;
    for n in 11..14 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let owner = f.addr.owner();
    let inbound = Hop::new(33).establish(&mut f.pool, &mut f.env, owner, None);
    f.addr
        .attach(&f.pool, &f.env, &[inbound], &[f.outbound])
        .unwrap();
    assert!(!f.addr.is_published());
    poll_fn(|cx| f.addr.poll_ready(cx)).await;
    let mut recipients = HashSet::new();
    let mut ack = [0; 12];
    for wave in 0..2 {
        for _ in 0..PARALLEL {
            let Delivery::Router(router) = f.next().unwrap().delivery else {
                panic!()
            };
            assert!(recipients.insert(router));
        }
        let token = f.addr.published.as_ref().unwrap().tokens[0].0;
        if wave == 0 {
            ack[..4].copy_from_slice(&token.to_be_bytes());
            f.sim.advance(ATTEMPT);
            f.addr.expire(f.env.now()).unwrap();
        } else {
            assert!(
                f.addr
                    .receive(
                        &f.env,
                        owner,
                        inbound,
                        message(MessageType::DeliveryStatus, &ack)
                    )
                    .is_err()
            );
            ack[..4].copy_from_slice(&token.to_be_bytes());
            f.addr
                .receive(
                    &f.env,
                    owner,
                    inbound,
                    message(MessageType::DeliveryStatus, &ack),
                )
                .unwrap();
            assert!(f.addr.is_published());
        }
    }
    assert!(f.addr.published.is_none());
}

#[tokio::test]
async fn retries_use_fresh_credentials_and_skip_the_return_gateway() {
    let mut f = Fixture::new().await;
    f.dir.direct(Hop::new(32).record).unwrap();
    for n in 40..52 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let peer = DestHash::new([77; 32]);
    let mut seen: HashSet<_> = f.launch(peer).into_iter().collect();
    let mut asked: HashSet<_> = seen.iter().map(|t| f.addr.lookups[t].router).collect();
    while asked.len() < MAX_ASKED {
        // Every query in flight lapses; each is replaced.
        f.sim.advance(QUERY_FLOOR);
        f.addr.expire(f.env.now()).unwrap();
        while f.next().is_some() {}
        for tag in &f.addr.batches[&peer].tags {
            assert!(seen.insert(*tag));
            // A floodfill that did not answer is not asked again.
            assert!(asked.insert(f.addr.lookups[tag].router));
        }
    }
    assert_eq!(asked.len(), MAX_ASKED);
    // None is asked past the limit; the lookup waits for late answers to
    // its end.
    f.sim.advance(QUERY_FLOOR);
    f.addr.expire(f.env.now()).unwrap();
    assert!(f.next().is_none());
    assert_eq!(f.addr.batches[&peer].lapsed.len(), MAX_ASKED);
    f.sim.advance(LOOKUP_TIMEOUT);
    f.addr.expire(f.env.now()).unwrap();
    assert!(f.next().is_none());
    assert!(f.addr.lookups.is_empty() && f.addr.batches.is_empty());
    assert!(f.addr.lookup_deadlines.is_empty());
    assert_eq!(f.addr.port.input.capacity(), PENDING - 1);
}

fn negative(target: DestHash, from: RouterHash, referred: &[RouterHash]) -> Vec<u8> {
    let mut reply = target.as_bytes().to_vec();
    reply.push(referred.len() as u8);
    for hash in referred {
        reply.extend(hash.as_bytes());
    }
    reply.extend(from.as_bytes());
    reply
}

impl Fixture {
    /// Why garlic under `tag` that nothing can open was dropped here; none
    /// when it was handed to the pump.
    fn garlic(&mut self, tag: [u8; 8]) -> Option<Discard> {
        let mut body = 48u32.to_be_bytes().to_vec();
        body.extend(tag);
        body.extend([7; 40]);
        let mut wire = message(MessageType::Garlic, &body);
        wire.expiration_ms += 600_000;
        let (owner, inbound) = (self.addr.owner(), self.inbound);
        self.addr
            .receive_packet(&self.env, owner, inbound, wire, None, None)
            .err()
            .map(|dropped| dropped.reason)
    }

    /// Lookup results, and the pump's own input, kept open so the pump
    /// keeps running.
    fn results(&mut self) -> (mpsc::Receiver<Input>, mpsc::Sender<Input>) {
        let (tx, rx) = mpsc::channel(4);
        (rx, std::mem::replace(&mut self.addr.port.input, tx))
    }

    /// The lookups that ended since the last call.
    fn lookups_ended(&mut self) -> Vec<crate::events::LeaseLookup> {
        // `verified` completes outside a turn, which flushes on its own.
        self.addr.events.flush(&self.env);
        (self.env.events().into_iter())
            .filter_map(|event| match event {
                crate::events::Event::Lease(crate::events::LeaseSet::Lookup(lookup)) => {
                    Some(lookup)
                }
                _ => None,
            })
            .collect()
    }

    fn refuse_all(&mut self, target: DestHash) {
        let Some(batch) = self.addr.batches.get(&target) else {
            return;
        };
        for tag in batch.tags.clone() {
            let from = self.addr.lookups[&tag].router;
            let reply = negative(target, from, &[]);
            self.answer(tag, message(MessageType::DatabaseSearchReply, &reply))
                .unwrap();
        }
    }
}

#[tokio::test]
async fn a_floodfill_that_answered_not_found_is_not_asked_again() {
    let mut f = Fixture::new().await;
    let (mut results, _pump) = f.results();
    let target = DestHash::new([67; 32]);
    f.launch(target);
    f.refuse_all(target);
    assert_eq!(f.addr.counts.lease_sets().not_found, PARALLEL as u64);
    f.sim.advance(RETRY);
    f.addr.expire(f.env.now()).unwrap();
    // Every floodfill known was asked: the lookup ends, with its cause.
    assert!(f.next().is_none());
    assert!(matches!(
        results.try_recv(),
        Ok(Input::Lookup(t, Err(Error::Open(Unreached::NotFound)))) if t == target
    ));
    assert!(f.addr.lookups.is_empty() && f.addr.batches.is_empty());
}

#[tokio::test]
async fn a_lease_set_two_referrals_away_is_found() {
    let mut f = Fixture::new().await;
    let (mut results, _pump) = f.results();
    let (target, wire) = signed_lease(&mut f.env);
    f.launch(target);
    let (near, nearest) = (Hop::new(63), Hop::new(64));
    for referred in [&near, &nearest] {
        let hash = referred.record.hash();
        let tag = f.addr.batches[&target].tags[0];
        let from = f.addr.lookups[&tag].router;
        let reply = negative(target, from, &[hash]);
        f.answer(tag, message(MessageType::DatabaseSearchReply, &reply))
            .unwrap();
        // The referred router's record is asked of the floodfill that
        // named it, then the referred router is asked.
        let probe = f.next().unwrap();
        assert!(matches!(probe.delivery, Delivery::Router(h) if h == from));
        let store = referred.store();
        f.probe_answer(hash, message(MessageType::DatabaseStore, &store))
            .unwrap();
        f.verified().await;
        f.refuse_all(target);
        f.sim.advance(RETRY);
        f.addr.expire(f.env.now()).unwrap();
        let ask = f.next().unwrap();
        assert!(matches!(ask.delivery, Delivery::Router(h) if h == hash));
        assert!(f.next().is_none());
    }
    let tag = f.addr.batches[&target].tags[0];
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    f.answer(tag, store).unwrap();
    f.verified().await;
    assert_eq!(f.addr.counts.lease_sets().found, 1);
    assert!(matches!(results.try_recv(), Ok(Input::Lookup(t, Ok(_))) if t == target));
    assert_eq!(
        f.lookups_ended(),
        [crate::events::LeaseLookup {
            end: crate::events::LookupEnd::Found,
            ms: 2 * RETRY.as_millis() as u32,
            asked: 5,
            referred: 2,
            lapsed: 0,
            late: 0,
        }]
    );
}

#[tokio::test]
async fn a_lease_set_sent_after_its_query_lapsed_completes_the_lookup() {
    let mut f = Fixture::new().await;
    for n in 40..44 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let (mut results, _pump) = f.results();
    let (target, wire) = signed_lease(&mut f.env);
    let first = f.launch(target);
    f.sim.advance(ATTEMPT);
    f.addr.expire(f.env.now()).unwrap();
    assert_eq!(f.addr.counts.lease_sets().timed_out, PARALLEL as u64);
    for _ in 0..PARALLEL {
        assert!(matches!(f.next().unwrap().delivery, Delivery::Router(_)));
    }
    let second = f.addr.batches[&target].tags.clone();
    assert_eq!(second.len(), PARALLEL);
    assert!(second.iter().all(|t| !first.contains(t)));
    // A late not-found from the first round does not end the second.
    let from = f.addr.lookups[&first[1]].router;
    let reply = negative(target, from, &[]);
    f.answer(first[1], message(MessageType::DatabaseSearchReply, &reply))
        .unwrap();
    assert_eq!(f.addr.batches[&target].tags, second);
    // The first round's floodfill that holds it answers late.
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    f.answer(first[0], store).unwrap();
    f.verified().await;
    assert_eq!(f.addr.counts.lease_sets().found, 1);
    assert!(matches!(results.try_recv(), Ok(Input::Lookup(t, Ok(_))) if t == target));
    assert!(f.addr.lookups.is_empty() && f.addr.batches.is_empty());
    // Three lapsed, demoting their floodfills; two of them answered late.
    assert_eq!(
        f.lookups_ended(),
        [crate::events::LeaseLookup {
            end: crate::events::LookupEnd::Found,
            ms: ATTEMPT.as_millis() as u32,
            asked: 2 * PARALLEL as u8,
            referred: 0,
            lapsed: PARALLEL as u8,
            late: 2,
        }]
    );
}

#[tokio::test]
async fn a_silent_floodfill_does_not_hold_back_the_others() {
    let mut f = Fixture::new().await;
    for n in 40..44 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let (mut results, _pump) = f.results();
    let (target, wire) = signed_lease(&mut f.env);
    let began = f.env.now();
    let tags = f.launch(target);
    f.sim.advance(Duration::from_millis(500));
    // Two say not found; the third stays silent.
    for &tag in &tags[..2] {
        let from = f.addr.lookups[&tag].router;
        let reply = negative(target, from, &[]);
        f.answer(tag, message(MessageType::DatabaseSearchReply, &reply))
            .unwrap();
    }
    // Their places are taken at once.
    assert!(f.next().is_some() && f.next().is_some() && f.next().is_none());
    let batch = &f.addr.batches[&target];
    assert_eq!((batch.tags.len(), batch.attempt.tried.len()), (PARALLEL, 5));
    let holder = batch.tags[1];
    f.sim.advance(Duration::from_millis(500));
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    f.answer(holder, store).unwrap();
    f.verified().await;
    assert!(matches!(results.try_recv(), Ok(Input::Lookup(t, Ok(_))) if t == target));
    assert_eq!(f.env.now() - began, Duration::from_secs(1));
    assert_eq!(f.addr.counts.lease_sets().timed_out, 0);
    assert!(f.addr.lookups.is_empty() && f.addr.query_deadlines.is_empty());
}

#[tokio::test]
async fn eight_not_founds_end_the_lookup_as_they_arrive() {
    let mut f = Fixture::new().await;
    for n in 40..50 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let (mut results, _pump) = f.results();
    let target = DestHash::new([67; 32]);
    let began = f.env.now();
    f.launch(target);
    let mut answered = 0;
    while let Some(batch) = f.addr.batches.get(&target) {
        let tag = batch.tags[0];
        f.sim.advance(Duration::from_millis(200));
        let from = f.addr.lookups[&tag].router;
        let reply = negative(target, from, &[]);
        f.answer(tag, message(MessageType::DatabaseSearchReply, &reply))
            .unwrap();
        answered += 1;
        while f.next().is_some() {}
    }
    assert_eq!(answered, MAX_ASKED);
    assert!(matches!(
        results.try_recv(),
        Ok(Input::Lookup(t, Err(Error::Open(Unreached::NotFound)))) if t == target
    ));
    assert!(f.env.now() - began < LOOKUP_TIMEOUT);
    assert_eq!(f.addr.counts.lease_sets().queries_sent, MAX_ASKED as u64);
    assert_eq!(
        f.lookups_ended(),
        [crate::events::LeaseLookup {
            end: crate::events::LookupEnd::Missed(Missed::NotFound),
            ms: 200 * MAX_ASKED as u32,
            asked: MAX_ASKED as u8,
            referred: 0,
            lapsed: 0,
            late: 0,
        }]
    );
    assert!(f.addr.lookup_deadlines.is_empty() && f.addr.query_deadlines.is_empty());
}

#[test]
fn a_query_lapses_after_the_measured_round_trip_within_its_bounds() {
    let mut rtt = Rtt::default();
    assert_eq!(rtt.timeout(), QUERY_FLOOR);
    rtt.sample(Duration::from_millis(400));
    assert_eq!(rtt.timeout(), QUERY_FLOOR);
    let mut slow = Rtt::default();
    slow.sample(Duration::from_secs(2));
    // 2 s, and four times half of it.
    assert_eq!(slow.timeout(), Duration::from_secs(6));
    slow.sample(Duration::from_secs(9));
    assert_eq!(slow.timeout(), QUERY_CAP);
}

/// The answers to queries that ended while the queries were out: the other
/// queries of a lookup one answer completed, a verification and a router's
/// record past their time. Each is known by its tag and dropped, and never
/// reaches the pump, where garlic it cannot read makes a silent session
/// look broken. A tag no query had, or one past its bound, goes there.
#[tokio::test]
async fn an_answer_to_a_query_that_ended_is_known_and_never_reaches_the_pump() {
    let mut f = Fixture::new().await;
    for n in 11..17 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    f.publish_acknowledged(33).await;
    let (_, verify, ..) = f.verify_due();
    let source = f.dir.iter().next().unwrap().hash();
    let probed = RouterHash::new([51; 32]);
    let until = f.env.now() + ATTEMPT;
    f.addr.resolver.suggest(source, probed, until);
    while f.next().is_some() {}
    let (_, probe) = f.addr.resolver.secret(probed);
    f.sim.advance(ATTEMPT);
    f.addr.expire(f.env.now()).unwrap();
    while f.next().is_some() {}
    let (target, wire) = signed_lease(&mut f.env);
    let tags = f.launch(target);
    f.answer(
        tags[0],
        Message::parse(Header::Standard, &wire, 8192).unwrap(),
    )
    .unwrap();
    f.verified().await;
    assert!(f.addr.lookups.is_empty());
    let (mut pump, _open) = f.results();
    let ended = [tags[1], tags[2], verify, probe];
    for tag in ended {
        assert_eq!(f.garlic(tag), Some(Discard::LateAnswer));
    }
    assert!(pump.try_recv().is_err());
    assert_eq!(f.garlic([0xa5; 8]), None);
    assert!(matches!(pump.try_recv(), Ok(Input::Packet(..))));
    f.sim.advance(LATE_ANSWER);
    f.addr.expire(f.env.now()).unwrap();
    for tag in ended {
        assert_eq!(f.garlic(tag), None);
        assert!(matches!(pump.try_recv(), Ok(Input::Packet(..))));
    }
}

/// An address keeps the tags of at most `MAX_ASKED` ended queries for each
/// lookup it may have out, and each is charged.
#[tokio::test]
async fn the_tags_of_ended_queries_are_bounded_and_charged() {
    let mut f = Fixture::new().await;
    let limit = MAX_ASKED * f.addr.budget.lookups_per_address();
    let before = f.addr.budget.used(Class::Directory);
    let now = f.env.now();
    for n in 0..limit as u64 + 5 {
        f.addr.spend(n.to_be_bytes(), now);
    }
    assert_eq!(f.addr.spent.len(), limit);
    assert_eq!(
        f.addr.budget.used(Class::Directory) - before,
        limit * Spent::<Instant>::ENTRY_BYTES
    );
    f.addr.expire(now + LATE_ANSWER).unwrap();
    assert_eq!(f.addr.spent.len(), 0);
    assert_eq!(f.addr.budget.used(Class::Directory), before);
}

#[tokio::test]
async fn a_referral_is_asked_when_its_record_arrives() {
    let mut f = Fixture::new().await;
    let target = DestHash::new([67; 32]);
    let tags = f.launch(target);
    let referred = Hop::new(63);
    let hash = referred.record.hash();
    let from = f.addr.lookups[&tags[0]].router;
    let reply = negative(target, from, &[hash]);
    f.answer(tags[0], message(MessageType::DatabaseSearchReply, &reply))
        .unwrap();
    // Its record is asked of the floodfill that named it; the place it
    // freed waits for it while the other two are in flight.
    let probe = f.next().unwrap();
    assert!(matches!(probe.delivery, Delivery::Router(h) if h == from));
    assert!(f.next().is_none());
    f.sim.advance(Duration::from_millis(700));
    let store = referred.store();
    f.probe_answer(hash, message(MessageType::DatabaseStore, &store))
        .unwrap();
    f.verified().await;
    let ask = f.next().unwrap();
    assert!(matches!(ask.delivery, Delivery::Router(h) if h == hash));
    let batch = &f.addr.batches[&target];
    assert_eq!(batch.tags.len(), PARALLEL);
    assert_eq!(f.addr.lookups[batch.tags.last().unwrap()].router, hash);
}

#[tokio::test]
async fn a_silent_floodfill_is_asked_last_until_it_answers_or_its_silence_ages() {
    let mut f = Fixture::new().await;
    for n in 40..44 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let (_results, _pump) = f.results();
    let first = DestHash::new([67; 32]);
    let tags = f.launch(first);
    let silent: Vec<_> = tags.iter().map(|t| f.addr.lookups[t].router).collect();
    f.sim.advance(QUERY_FLOOR);
    f.addr.expire(f.env.now()).unwrap();
    while f.next().is_some() {}
    // One of them answers late, and is ranked as before again.
    let reply = negative(first, silent[0], &[]);
    f.answer(tags[0], message(MessageType::DatabaseSearchReply, &reply))
        .unwrap();
    let now = f.env.now();
    assert!(f.next().is_none());
    assert!(!f.dir.demoted(&silent[0], now));
    assert!(f.dir.demoted(&silent[1], now) && f.dir.demoted(&silent[2], now));
    // Another lookup asks every floodfill, the two silent ones last.
    let second = DestHash::new([68; 32]);
    f.launch(second);
    let mut asked = Vec::new();
    while let Some(batch) = f.addr.batches.get(&second) {
        let tag = batch.tags[0];
        let from = f.addr.lookups[&tag].router;
        asked.push(from);
        let reply = negative(second, from, &[]);
        f.answer(tag, message(MessageType::DatabaseSearchReply, &reply))
            .unwrap();
        while f.next().is_some() {}
    }
    assert_eq!(asked.len(), 7);
    let last: HashSet<_> = asked[5..].iter().copied().collect();
    assert_eq!(last, HashSet::from([silent[1], silent[2]]));
    // Their silence ages out, and its bytes go back.
    assert!(f.dir.silence_held().1 > 0);
    f.sim.advance(crate::directory::SILENT_FOR);
    f.addr.expire(f.env.now()).unwrap();
    while f.next().is_some() {}
    assert!(!f.dir.demoted(&silent[1], f.env.now()));
    // The first lookup's later queries lapsed in that time; it has ended,
    // and once theirs ages too nothing is held.
    assert!(f.addr.batches.is_empty());
    f.sim.advance(crate::directory::SILENT_FOR);
    f.addr.expire(f.env.now()).unwrap();
    assert!(f.next().is_none());
    assert_eq!(f.dir.silence_held(), (0, 0));
}

#[tokio::test]
async fn a_floodfill_whose_record_is_over_three_hours_old_is_asked_last() {
    let mut f = Fixture::new().await;
    let fresh: HashSet<_> = (8..11).map(|n| Hop::new(n).record.hash()).collect();
    let old = MS - 3 * 60 * 60 * 1000 - 1000;
    let stale: Vec<_> = (40..44)
        .map(|n| Hop::signed(n, b"0.9.71", old).record)
        .collect();
    let stale_hashes: Vec<_> = stale.iter().map(Verified::hash).collect();
    for record in stale {
        f.dir.direct(record).unwrap();
    }
    // A record published just inside three hours is not stale.
    let edge = Hop::signed(44, b"0.9.71", MS - 3 * 60 * 60 * 1000).record;
    assert!(!f.dir.stale(&edge.hash(), UnixSeconds(u64::from(NOW))));
    assert!(f.dir.stale(&stale_hashes[0], UnixSeconds(u64::from(NOW))));
    // A target whose nearest floodfill is a stale one.
    let all: Vec<_> = fresh.iter().chain(&stale_hashes).copied().collect();
    let target = (60..=255)
        .map(|n| DestHash::new([n; 32]))
        .find(|target| {
            let ranked =
                weaver_i2p_proto::routing::closest(target.as_bytes(), u64::from(NOW), &all, 7)
                    .unwrap();
            stale_hashes.contains(&ranked[0])
        })
        .unwrap();
    let (_results, _pump) = f.results();
    f.launch(target);
    let mut asked = Vec::new();
    while let Some(batch) = f.addr.batches.get(&target) {
        let tag = batch.tags[0];
        let from = f.addr.lookups[&tag].router;
        asked.push(from);
        let reply = negative(target, from, &[]);
        f.answer(tag, message(MessageType::DatabaseSearchReply, &reply))
            .unwrap();
        while f.next().is_some() {}
    }
    assert_eq!(asked.len(), 7);
    // The three fresh floodfills are asked first, by distance; the stale
    // ones after.
    assert_eq!(asked[..3].iter().copied().collect::<HashSet<_>>(), fresh);
    assert_eq!(
        asked[3..].iter().copied().collect::<HashSet<_>>(),
        stale_hashes.iter().copied().collect()
    );
}

/// As Java's StoreJob, a publication stores to fresh floodfills before
/// nearer ones whose record is over three hours old.
#[tokio::test]
async fn a_store_goes_to_fresh_floodfills_before_nearer_stale_ones() {
    let mut f = Fixture::new().await;
    let fresh: HashSet<_> = (8..11).map(|n| Hop::new(n).record.hash()).collect();
    let old = MS - 3 * 60 * 60 * 1000 - 1000;
    // Eight floodfills in all: every one is in the window ranked.
    let stale: Vec<_> = (40..45)
        .map(|n| {
            let record = Hop::signed(n, b"0.9.71", old).record;
            let hash = record.hash();
            f.dir.direct(record).unwrap();
            hash
        })
        .collect();
    // By distance alone, a stale floodfill would be among the three sent.
    let owner = f.addr.port.owner;
    let all: Vec<_> = fresh.iter().chain(&stale).copied().collect();
    let ranked =
        weaver_i2p_proto::routing::closest(owner.as_bytes(), u64::from(NOW), &all, 16).unwrap();
    assert!(ranked[..PARALLEL].iter().any(|hash| stale.contains(hash)));
    assert_eq!(f.publish_acknowledged(33).await, fresh);
}

#[tokio::test]
async fn three_misses_answer_the_fourth_lookup_at_once_until_the_window_ends() {
    let mut f = Fixture::new().await;
    let (mut results, _pump) = f.results();
    let target = DestHash::new([67; 32]);
    let began = f.env.now();
    for _ in 0..misses::MAX_MISSES {
        f.launch(target);
        while f.addr.batches.contains_key(&target) {
            f.refuse_all(target);
            while f.next().is_some() {}
        }
        assert!(matches!(
            results.try_recv(),
            Ok(Input::Lookup(t, Err(Error::Open(Unreached::NotFound)))) if t == target
        ));
    }
    let sent = f.addr.counts.lease_sets().queries_sent;
    f.addr.queued = Some(Out::Lookup(target));
    assert!(f.next().is_none());
    assert!(matches!(
        results.try_recv(),
        Ok(Input::Lookup(t, Err(Error::Open(Unreached::Recently(Missed::NotFound))))) if t == target
    ));
    assert_eq!(f.addr.counts.lease_sets().queries_sent, sent);
    assert_eq!(f.addr.counts.lease_sets().cached_misses, 1);
    let ended: Vec<_> = f
        .lookups_ended()
        .into_iter()
        .map(|l| (l.end, l.asked))
        .collect();
    let missed = crate::events::LookupEnd::Missed(Missed::NotFound);
    let cached = crate::events::LookupEnd::Cached(Missed::NotFound);
    assert_eq!(ended, [(missed, 3), (missed, 3), (missed, 3), (cached, 0)]);
    assert!(f.addr.misses.held().1 > 0);
    // The window ends: it is forgotten and asked again.
    f.sim.advance(misses::WINDOW - (f.env.now() - began));
    f.addr.expire(f.env.now()).unwrap();
    assert_eq!(f.addr.misses.held(), (0, 0));
    f.launch(target);
}

#[tokio::test]
async fn an_unsupported_lease_set_type_ends_the_lookup_at_once() {
    let mut f = Fixture::new().await;
    for n in 40..44 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let (mut results, _pump) = f.results();
    let (target, wire) = signed_lease(&mut f.env);
    let tags = f.launch(target);
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    let mut legacy = store.payload.to_vec();
    // The store's type: an original LeaseSet.
    legacy[32] = (legacy[32] & !15) | 1;
    f.answer(tags[0], message(MessageType::DatabaseStore, &legacy))
        .unwrap();
    assert_eq!(f.addr.counts.lease_sets().unsupported, 1);
    f.refuse_all(target);
    f.addr.expire(f.env.now()).unwrap();
    // More floodfills are known, but none is asked.
    assert!(f.next().is_none());
    assert!(matches!(
        results.try_recv(),
        Ok(Input::Lookup(t, Err(Error::Open(Unreached::Refused(Refusal::Format(crate::address::LeaseSetType::Original)))))) if t == target
    ));
    assert!(f.addr.lookups.is_empty() && f.addr.batches.is_empty());
}

#[tokio::test]
async fn an_unsupported_lease_set_type_counts_as_a_miss_and_its_cached_answer_keeps_the_type() {
    use crate::address::LeaseSetType;
    let mut f = Fixture::new().await;
    for n in 40..44 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let (mut results, _pump) = f.results();
    let (target, wire) = signed_lease(&mut f.env);
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    let mut encrypted = store.payload.to_vec();
    // The store's type: an encrypted lease set.
    encrypted[32] = (encrypted[32] & !15) | 5;
    let refused = Refusal::Format(LeaseSetType::Encrypted);
    for _ in 0..misses::MAX_MISSES {
        let tags = f.launch(target);
        f.answer(tags[0], message(MessageType::DatabaseStore, &encrypted))
            .unwrap();
        while f.next().is_some() {}
        assert!(f.addr.batches.is_empty());
        assert!(matches!(
            results.try_recv(),
            Ok(Input::Lookup(t, Err(Error::Open(Unreached::Refused(r))))) if t == target && r == refused
        ));
    }
    // Neither a plain miss nor a malformed store: the type is carried.
    f.addr.queued = Some(Out::Lookup(target));
    assert!(f.next().is_none());
    assert!(matches!(
        results.try_recv(),
        Ok(Input::Lookup(t, Err(Error::Open(Unreached::Recently(Missed::Refused(r)))))) if t == target && r == refused
    ));
    let ended: Vec<_> = f.lookups_ended().into_iter().map(|l| l.end).collect();
    let missed = crate::events::LookupEnd::Missed(Missed::Refused(refused));
    let cached = crate::events::LookupEnd::Cached(Missed::Refused(refused));
    assert_eq!(ended, [missed, missed, missed, cached]);
}

// Lookups found, missed into the cache, answered from it and left
// unanswered give back what they held once they end and the miss window
// closes: every class returns to what the address held before them.
#[tokio::test]
async fn lookups_that_ended_and_aged_out_leave_the_idle_bytes() {
    let mut f = Fixture::new().await;
    let (mut results, _pump) = f.results();
    let used = |f: &Fixture| Class::ALL.map(|class| f.addr.budget.used(class));
    let idle = used(&f);
    let (found, wire) = signed_lease(&mut f.env);
    let tags = f.launch(found);
    let store = Message::parse(Header::Standard, &wire, 8192).unwrap();
    f.answer(tags[0], store).unwrap();
    f.verified().await;
    assert!(matches!(results.try_recv(), Ok(Input::Lookup(t, Ok(_))) if t == found));
    for n in 0..3 {
        let target = DestHash::new([70 + n; 32]);
        for _ in 0..misses::MAX_MISSES {
            f.launch(target);
            while f.addr.batches.contains_key(&target) {
                f.refuse_all(target);
                while f.next().is_some() {}
            }
            assert!(results.try_recv().is_ok());
        }
        f.addr.queued = Some(Out::Lookup(target));
        assert!(f.next().is_none());
        assert!(matches!(
            results.try_recv(),
            Ok(Input::Lookup(t, Err(Error::Open(Unreached::Recently(_))))) if t == target
        ));
    }
    let silent = DestHash::new([80; 32]);
    f.launch(silent);
    let grown = used(&f);
    assert!(grown[Class::Directory as usize] > idle[Class::Directory as usize]);
    while f.addr.batches.contains_key(&silent) {
        f.sim.advance(Duration::from_secs(1));
        f.addr.expire(f.env.now()).unwrap();
        while f.next().is_some() {}
    }
    assert!(matches!(results.try_recv(), Ok(Input::Lookup(t, Err(_))) if t == silent));
    // The last miss's window ends, and the turn after its timer drops
    // the silences too.
    f.sim.advance(misses::WINDOW);
    f.addr.expire(f.env.now()).unwrap();
    assert!(f.next().is_none());
    assert!(f.addr.lookups.is_empty() && f.addr.batches.is_empty());
    assert_eq!(f.dir.silence_held(), (0, 0));
    assert_eq!(f.addr.misses.held(), (0, 0));
    assert_eq!(used(&f), idle);
}

fn packet(budget: &Budget, id: u32) -> Out {
    let mut msg = message(MessageType::DeliveryStatus, &[0; 12]);
    msg.id = id;
    let packet = crate::address::sessions::Delivery {
        receipt: None,
        via: None,
        peer: DestHash::new([0; 32]),
        gateway: Lease {
            gateway: RouterHash::new([45; 32]),
            tunnel: 77,
            expires: NOW + 30,
        },
        turn: 0,
        wire: crate::tunnels::Standard::encode(msg).unwrap(),
    };
    let charge = budget.charge(Class::Links, packet.wire.len()).unwrap();
    Out::Packet(packet, charge)
}

#[tokio::test]
async fn blocked_lookup_completions_share_turns_with_fresh_output() {
    let mut f = Fixture::new().await;
    let (output, rx) = mpsc::channel(4);
    let (tx, mut input) = mpsc::channel(4);
    let _pump_output = std::mem::replace(&mut f.addr.port.out, rx);
    let _pump_input = std::mem::replace(&mut f.addr.port.input, tx);
    let peers = [1, 2, 3, 4].map(|id| DestHash::new([id; 32]));
    for (i, peer) in peers.iter().enumerate() {
        output.try_send(packet(&f.addr.budget, i as u32)).unwrap();
        f.addr
            .port
            .input
            .try_send(Input::Lookup(f.addr.port.owner, Err(Error::Unreachable)))
            .unwrap();
        let mut attempt = Attempt::new(Out::Lookup(*peer), f.env.now());
        attempt.until = f.env.now();
        f.addr.ready.push_back(attempt);
    }
    // Failure to deliver one completion cannot park the whole address.
    for id in 0..4 {
        assert!(f.next().is_none());
        assert_eq!(f.next().unwrap().wire.message().id, id);
    }
    assert!(f.addr.ready.is_empty());
    assert_eq!(f.addr.retries.len(), 4);
    assert_eq!(f.addr.deadline(), Some(f.env.now() + RETRY));
    for _ in 0..4 {
        input.try_recv().unwrap();
    }
    f.sim.advance(RETRY);
    f.addr.expire(f.env.now()).unwrap();
    for peer in peers {
        assert!(f.next().is_none());
        assert!(
            matches!(input.try_recv(), Ok(Input::Lookup(target, Err(Error::Open(Unreached::NoTunnels)))) if target == peer)
        );
    }
    assert!(f.addr.ready.is_empty() && f.addr.retries.is_empty());
}

#[tokio::test]
async fn a_burst_spans_turns_and_retains_charges_across_a_path_gap() {
    let mut f = Fixture::new().await;
    let (tx, rx) = mpsc::channel(5);
    let _pump_output = std::mem::replace(&mut f.addr.port.out, rx);
    let baseline = f.addr.budget.used(Class::Links);
    for id in 1..=5 {
        tx.try_send(packet(&f.addr.budget, id)).unwrap();
    }
    for id in 1..=4 {
        let sent = f.next().unwrap();
        assert_eq!(
            Message::parse(Header::Standard, &sent.wire, 4096)
                .unwrap()
                .id,
            id
        );
    }
    assert!(
        f.addr
            .poll_ready(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    f.pool.remove(f.outbound);
    assert!(matches!(
        f.addr.try_next(&f.pool, &mut f.dir, &mut f.env),
        Err(Error::Unreachable)
    ));
    let owner = f.addr.owner();
    let via = Hop::new(32).establish(&mut f.pool, &mut f.env, owner, Some(f.inbound));
    f.addr
        .attach(&f.pool, &f.env, &[f.inbound], &[via])
        .unwrap();
    let mut queued = f.next().unwrap();
    assert_eq!(
        Message::parse(Header::Standard, &queued.wire, 4096)
            .unwrap()
            .id,
        5
    );
    assert!(queued.current(&f.addr, f.env.now()));
    assert_eq!(
        f.addr.budget.used(Class::Links),
        baseline + queued.wire.len()
    );
    f.pool.remove(via);
    let replacement = Hop::new(32).establish(&mut f.pool, &mut f.env, owner, Some(f.inbound));
    f.addr
        .attach(&f.pool, &f.env, &[f.inbound], &[replacement])
        .unwrap();
    queued
        .route(&f.addr, &f.pool, f.env.now(), |_| true)
        .unwrap();
    assert!(queued.via == replacement);
    assert!(queued.packets(&f.pool, f.env.now()).is_ok());
    f.sim.advance(Duration::from_secs(30));
    assert!(!queued.current(&f.addr, f.env.now()));
    drop(queued);
    assert_eq!(f.addr.budget.used(Class::Links), baseline);
    assert!(f.next().is_none());
}

#[tokio::test]
async fn stream_demand_counts_only_complete_batches_including_fragment_headers() {
    let mut f = Fixture::new().await;
    // The raw message fits in one cell until the tunnel delivery header.
    let mut payload = [0; 980];
    payload[..4].copy_from_slice(&976u32.to_be_bytes());
    let wire = crate::tunnels::Standard::encode(message(MessageType::Data, &payload)).unwrap();
    let charge = f.addr.budget.charge(Class::Links, wire.len()).unwrap();
    f.addr.queued = Some(Out::Packet(
        crate::address::sessions::Delivery {
            receipt: None,
            via: Some(f.outbound),
            peer: DestHash::new([0; 32]),
            gateway: Lease {
                gateway: RouterHash::new([45; 32]),
                tunnel: 77,
                expires: NOW + 600,
            },
            turn: 0,
            wire,
        },
        charge,
    ));
    let queued = f.next().unwrap();
    let mut hop = Hop::new(32);
    let mut partial = queued.packets(&f.pool, f.env.now()).unwrap();
    partial.queue_next(&mut f.env, &mut hop).unwrap();
    let budget = &f.addr.budget;
    let free = budget.general_limit(Class::Links) - budget.used(Class::Links);
    let pressure = budget.charge(Class::Links, free).unwrap();
    assert!(partial.queue_next(&mut f.env, &mut hop).is_err());
    assert_eq!(queued.stream_cells(&partial), 0);
    drop(pressure);
    let mut retry = queued.packets(&f.pool, f.env.now()).unwrap();
    while !retry.is_empty() {
        retry.queue_next(&mut f.env, &mut hop).unwrap();
    }
    assert_eq!(queued.stream_cells(&retry), 2);
}

#[tokio::test]
async fn paced_packets_do_not_move_to_an_uncharged_alternative() {
    let mut f = Fixture::new().await;
    let owner = f.addr.owner();
    let other = Hop::new(32).establish(&mut f.pool, &mut f.env, owner, Some(f.inbound));
    f.addr
        .attach(&f.pool, &f.env, &[f.inbound], &[f.outbound, other])
        .unwrap();
    let path = crate::streaming::Path {
        via: f.outbound,
        lease: Lease {
            gateway: RouterHash::new([45; 32]),
            tunnel: 77,
            expires: NOW + 600,
        },
    };
    let packet = || crate::address::sessions::Delivery {
        receipt: Some(crate::streaming::Dispatch::fixture(path).receipt),
        via: Some(path.via),
        peer: DestHash::new([0; 32]),
        gateway: path.lease,
        turn: 0,
        wire: crate::tunnels::Standard::encode(message(MessageType::DeliveryStatus, &[0; 12]))
            .unwrap(),
    };
    f.addr.queued = Some(Out::Packet(
        packet(),
        f.addr.budget.charge(Class::Links, 1).unwrap(),
    ));
    let mut queued = f.next().unwrap();
    queued
        .route(&f.addr, &f.pool, f.env.now(), |_| false)
        .unwrap();
    assert!(queued.via == path.via);
    assert_eq!(f.addr.received_bytes(), 0);
    f.addr.port.outbound.send_modify(|offer| {
        Arc::make_mut(offer).grants = vec![(f.outbound, 8192)];
    });
    f.addr.offer_paths(|id| id == other);
    assert!(f.addr.port.outbound.borrow().ids == [other]);
    assert!(queued.current(&f.addr, f.env.now()));
    f.addr.offer_paths(|_| true);
    assert!(f.addr.port.outbound.borrow().ids == [f.outbound, other]);
    assert!(f.addr.port.outbound.borrow().grants == [(f.outbound, 8192)]);
    f.pool.remove(path.via);
    f.addr
        .attach(&f.pool, &f.env, &[f.inbound], &[other])
        .unwrap();
    assert!(!queued.current(&f.addr, f.env.now()));
    assert!(
        queued
            .route(&f.addr, &f.pool, f.env.now(), |_| true)
            .is_err()
    );
    f.addr.queued = Some(Out::Packet(
        packet(),
        f.addr.budget.charge(Class::Links, 1).unwrap(),
    ));
    assert!(f.next().is_none());
    assert!(f.addr.queued.is_none());
}

#[tokio::test]
async fn sticky_outbound_fails_over_and_address_expires_with_its_paths() {
    let mut f = Fixture::new().await;
    let fallback = Hop::new(32).establish(&mut f.pool, &mut f.env, f.addr.owner(), Some(f.inbound));
    f.addr
        .attach(&f.pool, &f.env, &[f.inbound], &[f.outbound, fallback])
        .unwrap();
    assert!(f.addr.is_published());
    for (via, expected, retire) in [
        (None, f.outbound, false),
        (None, f.outbound, false),
        (Some(fallback), fallback, false),
        (Some(f.inbound), f.outbound, false),
        (Some(f.outbound), fallback, true),
        (None, fallback, false),
    ] {
        if retire {
            f.pool.remove(f.outbound);
        }
        let packet = crate::address::sessions::Delivery {
            receipt: None,
            via,
            peer: DestHash::new([0; 32]),
            gateway: Lease {
                gateway: RouterHash::new([45; 32]),
                tunnel: 77,
                expires: NOW + 600,
            },
            turn: 0,
            wire: crate::tunnels::Standard::encode(message(MessageType::DeliveryStatus, &[0; 12]))
                .unwrap(),
        };
        f.addr.queued = Some(Out::Packet(
            packet,
            f.addr.budget.charge(Class::Links, 1).unwrap(),
        ));
        assert!(f.next().unwrap().via == expected);
    }
    f.sim.advance(Duration::from_secs(601));
    f.addr.expire(f.env.now()).unwrap();
    assert!(!f.addr.is_published());
}

#[tokio::test]
async fn a_floodfill_older_than_0_9_62_is_never_asked_to_store() {
    let mut f = Fixture::new().await;
    let target = f.addr.port.owner;
    let seconds = crate::tcp::wall(&f.env).unwrap() / 1000;
    let current: Vec<_> = (8..11).map(|n| Hop::new(n).record.hash()).collect();
    // An old router that would rank first among the floodfills.
    let old = (60..120)
        .map(|n| Hop::versioned(n, b"0.9.61"))
        .find(|hop| {
            let mut all = current.clone();
            all.push(hop.record.hash());
            weaver_i2p_proto::routing::closest(target.as_bytes(), seconds, &all, 1).unwrap()[0]
                == hop.record.hash()
        })
        .unwrap();
    assert!(!old.record.is_floodfill());
    let hash = old.record.hash();
    f.dir.direct(old.record).unwrap();
    let owner = f.addr.owner();
    let inbound = Hop::new(33).establish(&mut f.pool, &mut f.env, owner, None);
    f.addr
        .attach(&f.pool, &f.env, &[inbound], &[f.outbound])
        .unwrap();
    poll_fn(|cx| f.addr.poll_ready(cx)).await;
    let mut recipients = HashSet::new();
    while let Some(packet) = f.next() {
        let Delivery::Router(router) = packet.delivery else {
            panic!()
        };
        recipients.insert(router);
    }
    assert!(!recipients.contains(&hash));
    assert_eq!(recipients, current.into_iter().collect());
}

impl Fixture {
    /// Publish on a renewed inbound set and acknowledge one store. The
    /// floodfills sent the record are returned.
    async fn publish_acknowledged(&mut self, seed: u8) -> HashSet<RouterHash> {
        let owner = self.addr.owner();
        let extra = Hop::new(seed).establish(&mut self.pool, &mut self.env, owner, None);
        self.addr
            .attach(
                &self.pool,
                &self.env,
                &[self.inbound, extra],
                &[self.outbound],
            )
            .unwrap();
        poll_fn(|cx| self.addr.poll_ready(cx)).await;
        let stored = self.stores();
        let (token, path) = self.addr.published.as_ref().unwrap().tokens[0];
        let mut ack = [0; 12];
        ack[..4].copy_from_slice(&token.to_be_bytes());
        self.addr
            .receive(
                &self.env,
                owner,
                path,
                message(MessageType::DeliveryStatus, &ack),
            )
            .unwrap();
        assert!(self.addr.is_published());
        stored
    }

    /// The floodfills of one round of stores.
    fn stores(&mut self) -> HashSet<RouterHash> {
        let mut routers = HashSet::new();
        for _ in 0..PARALLEL {
            let packet = self.next().unwrap();
            assert!(matches!(packet.pending, Pending::Store(_)));
            let Delivery::Router(router) = packet.delivery else {
                panic!()
            };
            assert!(routers.insert(router));
        }
        routers
    }

    /// Wait out the verification delay and take its lookup: the floodfill
    /// asked, and the tag, key and tunnel its answer must use.
    fn verify_due(&mut self) -> (RouterHash, [u8; 8], [u8; 32], TunnelId) {
        self.sim
            .advance(VERIFY_AFTER + Duration::from_millis(VERIFY_JITTER_MS.into()));
        self.addr.expire(self.env.now()).unwrap();
        let packet = self.next().unwrap();
        let Pending::Verify(tag) = packet.pending else {
            panic!()
        };
        let Delivery::Router(router) = packet.delivery else {
            panic!()
        };
        let query = self.addr.verify.as_ref().unwrap().query.as_ref().unwrap();
        assert_eq!(query.router, router);
        (router, tag, *query.key, query.inbound)
    }

    /// The causes of the failed verifications since the last call.
    fn verify_misses(&mut self) -> Vec<crate::events::VerifyMiss> {
        self.addr.events.flush(&self.env);
        (self.env.events().into_iter())
            .filter_map(|event| match event {
                crate::events::Event::Lease(crate::events::LeaseSet::VerifyFailed { cause }) => {
                    Some(cause)
                }
                _ => None,
            })
            .collect()
    }
}

#[tokio::test]
async fn a_record_acknowledged_then_dropped_is_found_missing_and_sent_to_other_floodfills() {
    let mut f = Fixture::new().await;
    for n in 11..15 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let stored = f.publish_acknowledged(33).await;
    let (router, tag, key, inbound) = f.verify_due();
    assert!(!stored.contains(&router));
    let reply = negative(f.addr.port.owner, router, &[]);
    f.sealed_via(
        inbound,
        &key,
        tag,
        message(MessageType::DatabaseSearchReply, &reply),
    )
    .unwrap();
    let counts = f.addr.counts.lease_sets();
    assert_eq!(counts.verified, 0);
    assert_eq!(
        counts.verify_failed,
        crate::driver::VerifyFailures {
            not_found: 1,
            ..Default::default()
        }
    );
    assert_eq!(f.verify_misses(), [crate::events::VerifyMiss::NotFound]);
    assert!(!f.addr.is_published());
    // Sent again at once, inside the publish interval, to floodfills that
    // were not sent it before.
    let again = f.stores();
    assert!(again.is_disjoint(&stored));
    assert_eq!(
        f.addr.counts.lease_sets().publishes_sent,
        counts.publishes_sent + 1
    );
}

/// The floodfill asked holds the record only once it was flooded to it, so
/// the verification waits Java's 18 s at least, and asks a fresh floodfill
/// before a stale one.
#[tokio::test]
async fn a_verification_waits_for_the_flood_and_asks_a_fresh_floodfill_first() {
    let mut f = Fixture::new().await;
    let old = MS - 3 * 60 * 60 * 1000 - 1000;
    let stale: HashSet<_> = (11..21)
        .map(|n| {
            let record = Hop::signed(n, b"0.9.71", old).record;
            let hash = record.hash();
            f.dir.direct(record).unwrap();
            hash
        })
        .collect();
    let fresh: HashSet<_> = (8..11).map(|n| Hop::new(n).record.hash()).collect();
    let stored = f.publish_acknowledged(33).await;
    // Of the floodfills not sent it, the nearest is a stale one, and a fresh
    // one is left.
    let owner = f.addr.port.owner;
    let rest: Vec<_> = stale
        .iter()
        .chain(&fresh)
        .copied()
        .filter(|hash| !stored.contains(hash))
        .collect();
    let ranked =
        weaver_i2p_proto::routing::closest(owner.as_bytes(), u64::from(NOW), &rest, 16).unwrap();
    assert!(stale.contains(&ranked[0]));
    assert!(rest.iter().any(|hash| fresh.contains(hash)));
    // Nothing is asked before the delay.
    f.sim.advance(VERIFY_AFTER - Duration::from_secs(1));
    f.addr.expire(f.env.now()).unwrap();
    assert!(f.next().is_none());
    let (router, ..) = f.verify_due();
    assert!(fresh.contains(&router) && !stored.contains(&router));
}

/// As Java's verification: a floodfill that does not answer in time is
/// passed over at once for another, and only after four have been asked is
/// the record sent again.
#[tokio::test]
async fn an_unanswered_verification_asks_four_floodfills_then_sends_the_record_again() {
    let mut f = Fixture::new().await;
    for n in 11..17 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let stored = f.publish_acknowledged(33).await;
    let sent = f.addr.counts.lease_sets().publishes_sent;
    let (first, ..) = f.verify_due();
    let mut asked = vec![first];
    for _ in 1..VERIFY_TRIES {
        f.sim.advance(ATTEMPT - Duration::from_millis(1));
        f.addr.expire(f.env.now()).unwrap();
        assert!(f.next().is_none());
        f.sim.advance(Duration::from_millis(1));
        f.addr.expire(f.env.now()).unwrap();
        let packet = f.next().unwrap();
        assert!(matches!(packet.pending, Pending::Verify(_)));
        let Delivery::Router(router) = packet.delivery else {
            panic!()
        };
        assert!(!stored.contains(&router) && !asked.contains(&router));
        asked.push(router);
        assert!(f.next().is_none());
    }
    assert_eq!(f.addr.counts.lease_sets().verify_failed.total(), 0);
    assert!(f.verify_misses().is_empty());
    assert_eq!(f.addr.counts.lease_sets().publishes_sent, sent);
    f.sim.advance(ATTEMPT);
    f.addr.expire(f.env.now()).unwrap();
    assert_eq!(
        f.addr.counts.lease_sets().verify_failed,
        crate::driver::VerifyFailures {
            unanswered: 1,
            ..Default::default()
        }
    );
    assert_eq!(f.verify_misses(), [crate::events::VerifyMiss::Unanswered]);
    assert!(f.stores().is_disjoint(&stored));
}

#[tokio::test]
async fn a_floodfill_that_returns_another_record_fails_the_verification_as_different() {
    let mut f = Fixture::new().await;
    for n in 11..15 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let stored = f.publish_acknowledged(33).await;
    let (_, tag, key, inbound) = f.verify_due();
    let mut record = f.addr.verify.as_ref().unwrap().record.to_vec();
    *record.last_mut().unwrap() ^= 1;
    let mut store = f.addr.port.owner.as_bytes().to_vec();
    store.push(3);
    store.extend([0; 4]);
    store.extend_from_slice(&record);
    f.sealed_via(
        inbound,
        &key,
        tag,
        message(MessageType::DatabaseStore, &store),
    )
    .unwrap();
    assert_eq!(
        f.addr.counts.lease_sets().verify_failed,
        crate::driver::VerifyFailures {
            different: 1,
            ..Default::default()
        }
    );
    assert_eq!(f.verify_misses(), [crate::events::VerifyMiss::Different]);
    assert!(f.stores().is_disjoint(&stored));
}

#[tokio::test]
async fn a_floodfill_that_holds_the_record_verifies_it_and_is_asked_again_in_100_s() {
    let mut f = Fixture::new().await;
    for n in 11..15 {
        f.dir.direct(Hop::new(n).record).unwrap();
    }
    let stored = f.publish_acknowledged(33).await;
    let (router, tag, key, inbound) = f.verify_due();
    assert!(!stored.contains(&router));
    let record = f.addr.verify.as_ref().unwrap().record.clone();
    let mut store = f.addr.port.owner.as_bytes().to_vec();
    store.push(3);
    store.extend([0; 4]);
    store.extend_from_slice(&record);
    f.sealed_via(
        inbound,
        &key,
        tag,
        message(MessageType::DatabaseStore, &store),
    )
    .unwrap();
    let counts = f.addr.counts.lease_sets();
    assert_eq!((counts.verified, counts.verify_failed.total()), (1, 0));
    assert!(f.verify_misses().is_empty());
    assert!(f.addr.is_published());
    assert!(f.next().is_none());
    assert_eq!(
        f.addr.counts.lease_sets().publishes_sent,
        counts.publishes_sent
    );
    f.sim.advance(VERIFY_EVERY - Duration::from_secs(1));
    f.addr.expire(f.env.now()).unwrap();
    assert!(f.next().is_none());
    f.sim.advance(Duration::from_secs(1));
    f.addr.expire(f.env.now()).unwrap();
    let packet = f.next().unwrap();
    assert!(matches!(packet.pending, Pending::Verify(_)));
}

#[tokio::test]
async fn lease_changes_within_30_s_publish_twice_and_the_second_carries_the_newest() {
    let mut f = Fixture::new().await;
    let owner = f.addr.owner();
    let sent = f.addr.counts.lease_sets().publishes_sent;
    let hops: Vec<_> = (33..37)
        .map(|n| Hop::new(n).establish(&mut f.pool, &mut f.env, owner, None))
        .collect();
    for (i, &id) in hops.iter().enumerate() {
        f.addr
            .attach(&f.pool, &f.env, &[f.inbound, id], &[f.outbound])
            .unwrap();
        poll_fn(|cx| f.addr.poll_ready(cx)).await;
        if i == 0 {
            f.stores();
        } else {
            assert!(f.next().is_none());
        }
        f.sim.advance(Duration::from_secs(5));
        f.addr.expire(f.env.now()).unwrap();
    }
    assert!(f.next().is_none());
    f.sim.advance(PUBLISH_INTERVAL - Duration::from_secs(20));
    f.addr.expire(f.env.now()).unwrap();
    f.stores();
    let Out::Store(revision, _) = f.addr.published.as_ref().unwrap().attempt.item else {
        panic!()
    };
    assert_eq!(revision, f.addr.port.revision());
    assert_eq!(f.addr.counts.lease_sets().publishes_sent, sent + 2);
}

// The open is answered once the first signed store has gone to a
// floodfill, before any acknowledgement, as both reference routers do.
#[tokio::test]
async fn an_open_proceeds_once_the_first_store_is_sent_without_waiting_for_its_acknowledgement() {
    let budget = Budget::new(64).unwrap();
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(u64::from(NOW)));
    let mut env = sim.env(71);
    let generation = Generation(1);
    let (_caps, caps) = watch::channel(Capabilities {
        generation,
        route: Some(RouteKey([3; 32])),
        ipv4: None,
        ipv6: None,
    });
    let (_running, running) = watch::channel(());
    let workers = Arc::new(Workers::new(budget.clone()).unwrap());
    let (router, mut requests) =
        Requests::bind(budget.clone(), caps, generation, 2, workers, running).unwrap();
    let shape = Shape {
        quantity: 3,
        length: 1,
        variance: 0,
    };
    let mut opening = Box::pin(router.open_address(Options {
        inbound: shape,
        outbound: shape,
    }));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    let mut addr = requests.next(sim.env(128)).await.unwrap();
    let mut pool = Pool::new(RouterHash::new([1; 32]), generation, budget.clone(), 8).unwrap();
    let mut dir = Directory::new(budget).unwrap();
    for n in 8..11 {
        dir.direct(Hop::new(n).record).unwrap();
    }
    // No paths, so no lease set: the transport sends nothing and the open
    // has nothing to be answered with.
    assert!(addr.try_next(&pool, &mut dir, &mut env).unwrap().is_none());
    assert_eq!(addr.port.revision(), 0);
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    let mut hop = Hop::new(32);
    let owner = addr.owner();
    let inbound = hop.establish(&mut pool, &mut env, owner, None);
    let outbound = hop.establish(&mut pool, &mut env, owner, Some(inbound));
    addr.attach(&pool, &env, &[inbound], &[outbound]).unwrap();
    let first = addr.next(&pool, &mut dir, &mut env).await.unwrap();
    assert!(matches!(first.delivery, Delivery::Router(_)));
    addr.events.flush(&env);
    let lease_events: Vec<_> = (env.events().into_iter())
        .filter_map(|event| match event {
            crate::events::Event::Lease(lease) => Some(lease),
            _ => None,
        })
        .collect();
    assert!(matches!(
        lease_events[..],
        [crate::events::LeaseSet::Published { .. }]
    ));
    // No DeliveryStatus has come back.
    assert!(!addr.is_published());
    assert!(addr.published.is_some());
    let _address = tokio::select! {
        result = &mut opening => result.unwrap(),
        _ = addr.closed() => panic!("unexpected closure"),
    };
    addr.events.flush(&env);
    assert!(!(env.events().into_iter()).any(|event| matches!(
        event,
        crate::events::Event::Lease(crate::events::LeaseSet::Confirmed { .. })
    )));
}
