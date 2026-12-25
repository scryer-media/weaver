// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Each test reads the datagrams the far node would take: to which
//! destination and port, from which port, as protocol 17 or 18.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::*;
use crate::i2p::dht::codec::Message;
use crate::i2p::dht::id::testing::node_with_id;
use crate::i2p::dht::lookups::Holds;
use crate::i2p::dht::wire::LegDht;
use crate::i2p::fake::{FakeDht, FakeI2p, SentDht};
use crate::session_stats::i2p_dht::I2pDhtSnapshot;
use weaver_tunnel::i2p::session::Fault;

const PORT: u16 = 7000;

impl NodeHandle {
    /// The bytes the node's state holds, read on its turn: after every
    /// command sent before, and every datagram whose answer came before.
    async fn held(&self) -> usize {
        let (tx, rx) = oneshot::channel();
        self.commands.send(Command::Held(tx)).await.unwrap();
        rx.await.unwrap()
    }

    /// The node's counts once `done` holds of them.
    pub(crate) async fn until(&self, done: impl Fn(&I2pDhtSnapshot) -> bool) -> I2pDhtSnapshot {
        let mut changed = self.counters.subscribe();
        loop {
            let counted = self.counted();
            if done(&counted) {
                return counted;
            }
            changed.changed().await.unwrap();
        }
    }

    /// Runs the explore due next at once rather than at its time.
    pub(crate) async fn explore(&self) {
        self.commands.send(Command::Explore).await.unwrap();
    }
}

impl Node {
    /// The bytes the node's state holds beyond its own struct, counted as
    /// capacity (or entries, for the ordered maps) times entry size.
    pub(super) fn held_bytes(&self) -> usize {
        use std::mem::size_of;
        let walks: usize = self
            .walks
            .values()
            .map(|walk| {
                walk.candidates.len() * size_of::<([u8; ID_LEN], CompactNode)>()
                    + walk.asked.capacity() * size_of::<NodeId>()
                    + walk
                        .heard
                        .values()
                        .map(|(_, token)| {
                            size_of::<([u8; ID_LEN], (CompactNode, Option<Vec<u8>>))>()
                                + token.as_ref().map_or(0, Vec::capacity)
                        })
                        .sum::<usize>()
                    + walk.peers.capacity() * size_of::<DestHash>()
            })
            .sum();
        self.table.held_bytes()
            + self.tokens.held_bytes()
            + self.store.held_bytes()
            + self.announced.capacity() * size_of::<(Id20, Announcer)>()
            + self.limiter.held_bytes()
            + self.pending.capacity() * size_of::<(Tid, Pending)>()
            + self.deadlines.len() * size_of::<(Instant, Tid)>()
            + self.queue.waiting.lock().lookups.len() * size_of::<(u64, Lookup)>()
            + self.walks.capacity() * size_of::<(u64, Walk)>()
            + self.unsent.len() * size_of::<(Instant, u64)>()
            + walks
            + self.explores.capacity() * ID_LEN
    }
}

/// Draws counting up, so every id and token differs.
fn counting() -> Random {
    let next = Arc::new(AtomicU64::new(1));
    Arc::new(move |bytes: &mut [u8]| {
        for chunk in bytes.chunks_mut(8) {
            let n = next.fetch_add(1, Ordering::Relaxed).to_be_bytes();
            chunk.copy_from_slice(&n[..chunk.len()]);
        }
        Ok(())
    })
}

/// Draws counting up until the switch it hands back is set; then each
/// draw fails, as the system's source may.
fn failing_when_set() -> (Random, Arc<AtomicBool>) {
    let fail = Arc::new(AtomicBool::new(false));
    let counting = counting();
    let random: Random = Arc::new({
        let fail = Arc::clone(&fail);
        move |bytes: &mut [u8]| match fail.load(Ordering::Relaxed) {
            true => Err(getrandom::Error::UNEXPECTED),
            false => counting(bytes),
        }
    });
    (random, fail)
}

/// An id whose leading bytes are `lead`, the rest `fill`.
fn id(lead: &[u8], fill: u8) -> [u8; ID_LEN] {
    let mut id = [fill; ID_LEN];
    id[..lead.len()].copy_from_slice(lead);
    id
}

struct Harness {
    far: FakeDht,
    node: NodeHandle,
    own: CompactNode,
    _endpoint: Arc<crate::i2p::fake::FakeEndpoint>,
}

async fn harness() -> Harness {
    harness_with(counting()).await
}

async fn harness_with(random: Random) -> Harness {
    harness_paced(random, Pace::SIZED).await
}

/// Four walks at once, each begun as soon as a place is free.
const FEW: Pace = Pace {
    walks: 4,
    burst: 4,
    every: Duration::from_millis(1),
    pending: PENDING,
};

async fn harness_paced(random: Random, pace: Pace) -> Harness {
    let endpoint = FakeI2p::default().endpoint(1);
    let far = endpoint.dht();
    let own = node_with_id(id(&[0x00], 0x00), PORT, 0xee);
    let leg = LegDht::new(Arc::clone(&endpoint) as Arc<dyn crate::network::I2pLeg>);
    let ports = leg.bind(own.port).await.unwrap();
    assert_eq!(far.bound(), Some(PORT));
    let node = start(ports, own, random, pace, None);
    Harness {
        far,
        node,
        own,
        _endpoint: endpoint,
    }
}

fn tid(n: u8) -> Tid {
    Tid([n; 8])
}

impl Harness {
    /// `from` asks `ask`, repliable to our query port, as a node does.
    fn ask(&self, from: &CompactNode, tid: Tid, ask: &Ask<'_>) {
        let message = codec::query(&tid, &from.id, ask);
        self.far
            .deliver(from.hash, from.port.get(), Carry::Repliable, &message);
    }

    /// `from` replies raw to the port after our query port.
    fn answer(&self, from: &CompactNode, tid: &[u8], answer: &Answer<'_>) {
        let message = codec::response(tid, &from.id, answer);
        self.far
            .deliver(from.hash, from.port.get(), Carry::Raw, &message);
    }

    /// Our reply to `to`: raw, from our query port to the one after its.
    async fn reply_to(&mut self, to: &CompactNode) -> SentDht {
        let sent = self.far.next().await;
        assert_eq!(sent.to, to.hash);
        assert_eq!(sent.protocol(), 18);
        assert_eq!(sent.from_port, PORT);
        assert_eq!(sent.to_port, to.port.get() + 1);
        sent
    }

    /// Our query to `to`: repliable to its query port, from ours.
    async fn query_to(&mut self, to: &CompactNode) -> SentDht {
        let sent = self.far.next().await;
        assert_eq!(sent.to, to.hash);
        assert_eq!(sent.protocol(), 17);
        assert_eq!(sent.from_port, PORT);
        assert_eq!(sent.to_port, to.port.get());
        sent
    }

    /// `peer` pings and is answered: it is then in the table.
    async fn enter(&mut self, peer: &CompactNode, n: u8) {
        self.ask(peer, tid(n), &Ask::Ping);
        self.reply_to(peer).await;
    }
}

/// A torrent that always holds `holds`.
fn holding(holds: Holds) -> Holding {
    Arc::new(move || holds)
}

fn decoded(sent: &SentDht) -> Message<'_> {
    codec::decode(&sent.payload).unwrap()
}

fn response(sent: &SentDht) -> Response<'_> {
    match decoded(sent).body {
        Body::Response(response) => response,
        other => panic!("not a reply: {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_repliable_ping_is_answered_raw_and_its_sender_entered() {
    let mut h = harness().await;
    let peer = node_with_id(id(&[0x80], 1), 9000, 1);
    h.ask(&peer, tid(1), &Ask::Ping);
    let sent = h.reply_to(&peer).await;
    let message = decoded(&sent);
    assert_eq!(message.tid, &[1; 8]);
    let Body::Response(pong) = message.body else {
        panic!("not a reply");
    };
    assert_eq!(pong.from, h.own.id);
    let stats = h.node.counted();
    assert_eq!(stats.nodes, 1);
    assert_eq!(stats.asked(Method::Ping), 1);
}

#[tokio::test(start_paused = true)]
async fn raw_queries_and_unbound_senders_are_dropped_and_not_entered() {
    let mut h = harness().await;
    let peer = node_with_id(id(&[0x80], 1), 9000, 1);
    let other = node_with_id(id(&[0x40], 2), 9000, 2);
    // A ping that came raw.
    let ping = codec::query(&tid(1), &peer.id, &Ask::Ping);
    h.far.deliver(peer.hash, 9000, Carry::Raw, &ping);
    // A ping whose id is another destination's.
    h.far.deliver(other.hash, 9000, Carry::Repliable, &ping);
    // A ping from a port its id does not bind.
    h.far.deliver(peer.hash, 9001, Carry::Repliable, &ping);
    // A ping from port 65535: no port after it.
    h.far.deliver(peer.hash, u16::MAX, Carry::Repliable, &ping);
    // Not KRPC.
    h.far.deliver(peer.hash, 9000, Carry::Repliable, b"d1:xe");
    // A reply that came repliable.
    let pong = codec::response(&[1; 8], &peer.id, &Answer::Pong);
    h.far.deliver(peer.hash, 9000, Carry::Repliable, &pong);
    // A reply to nothing.
    h.answer(&peer, &[9; 8], &Answer::Pong);
    // Then one that is answered: everything before it was read.
    h.enter(&other, 2).await;
    let stats = h.node.counted();
    assert_eq!(stats.dropped(Dropped::RawQuery), 1);
    assert_eq!(stats.dropped(Dropped::Unbound), 3);
    assert_eq!(stats.dropped(Dropped::Unreadable), 1);
    assert_eq!(stats.dropped(Dropped::RepliableReply), 1);
    assert_eq!(stats.dropped(Dropped::Unmatched), 1);
    assert_eq!(stats.nodes, 1);
    assert!(h.far.try_next().is_none());
}

#[tokio::test(start_paused = true)]
async fn find_node_names_the_nearest_nodes_but_not_the_asker() {
    let mut h = harness().await;
    let peers: Vec<_> = (1..=3u8)
        .map(|n| node_with_id(id(&[0x80 | n], n), 9000 + u16::from(n), n))
        .collect();
    for (n, peer) in peers.iter().enumerate() {
        h.enter(peer, u8::try_from(n).unwrap()).await;
    }
    let target = id(&[0x83], 0);
    h.ask(&peers[0], tid(7), &Ask::FindNode { target: &target });
    let sent = h.reply_to(&peers[0]).await;
    let reply = response(&sent);
    assert_eq!(reply.token, None);
    let named: Vec<_> = reply.nodes().map(Result::unwrap).collect();
    assert_eq!(named, vec![peers[2], peers[1]]);
}

#[tokio::test(start_paused = true)]
async fn get_peers_hands_a_token_an_announce_redeems_it_and_others_then_get_the_peer() {
    let mut h = harness().await;
    let a = node_with_id(id(&[0x80], 1), 9000, 1);
    let b = node_with_id(id(&[0x40], 2), 9100, 2);
    let info_hash = Id20::new([0x55; 20]);
    let get = Ask::GetPeers {
        info_hash: &info_hash,
        noseed: false,
    };
    h.ask(&a, tid(1), &get);
    let sent = h.reply_to(&a).await;
    let reply = response(&sent);
    let token = reply.token.unwrap().to_vec();
    assert_eq!(token.len(), 8);
    assert!(reply.values.is_empty());

    // Announces come raw to the port after ours, as both references send
    // them; a token handed to `a` is not `b`'s to use.
    let announce = |from: &CompactNode, token: &[u8]| {
        codec::query(
            &tid(2),
            &from.id,
            &Ask::AnnouncePeer {
                info_hash: &info_hash,
                token,
                seed: false,
            },
        )
    };
    h.far
        .deliver(b.hash, 9100, Carry::Raw, &announce(&b, &token));
    h.far
        .deliver(a.hash, 9000, Carry::Raw, &announce(&a, &[0; 8]));
    h.far
        .deliver(a.hash, 9000, Carry::Raw, &announce(&a, &token));
    let sent = h.reply_to(&a).await;
    assert_eq!(response(&sent).from, h.own.id);
    assert_eq!(h.node.counted().dropped(Dropped::UnknownToken), 2);

    h.ask(&b, tid(3), &get);
    let sent = h.reply_to(&b).await;
    let reply = response(&sent);
    assert_eq!(reply.values, vec![a.hash]);
    assert!(reply.token.is_some());
    // The announcer itself is not handed back to itself.
    h.ask(&a, tid(4), &get);
    let sent = h.reply_to(&a).await;
    assert!(response(&sent).values.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_sender_past_its_limit_is_ignored() {
    let mut h = harness().await;
    let a = node_with_id(id(&[0x80], 1), 9000, 1);
    let b = node_with_id(id(&[0x40], 2), 9100, 2);
    for n in 0..60 {
        h.ask(&a, tid(n), &Ask::Ping);
    }
    for _ in 0..49 {
        h.reply_to(&a).await;
    }
    h.enter(&b, 99).await;
    assert_eq!(h.node.counted().dropped(Dropped::Limited), 11);
    assert!(h.far.try_next().is_none());
}

#[tokio::test(start_paused = true)]
async fn replies_stop_when_their_budget_is_spent_and_resume_as_it_refills() {
    let mut h = harness().await;
    let askers: Vec<_> = (1..=8u8)
        .map(|n| node_with_id(id(&[0x80 | n], n), 9000, n))
        .collect();
    for (n, asker) in askers.iter().enumerate() {
        h.enter(asker, u8::try_from(n).unwrap()).await;
    }
    // Each reply names 7 nodes: some 450 bytes.
    let target = id(&[0x80], 0);
    let find = Ask::FindNode { target: &target };
    for round in 0..5 {
        for (n, asker) in askers.iter().enumerate() {
            h.ask(asker, tid(10 + round * 8 + u8::try_from(n).unwrap()), &find);
        }
    }
    let asked = 5 * askers.len() as u64;
    let (mut answered, mut bytes) = (0, 0);
    while answered + h.node.counted().dropped(Dropped::Quota) < asked {
        while let Some(sent) = h.far.try_next() {
            answered += 1;
            bytes += sent.payload.len();
        }
        tokio::task::yield_now().await;
    }
    while let Some(sent) = h.far.try_next() {
        answered += 1;
        bytes += sent.payload.len();
    }
    assert!(answered > 0);
    assert!(h.node.counted().dropped(Dropped::Quota) > 0);
    // One reply may take the budget below zero, as in libtorrent.
    assert!(
        bytes < usize::try_from(DHT_UPLOAD_RATE_LIMIT).unwrap() + 500,
        "{bytes}"
    );

    // A second later the budget holds 8000 bytes again.
    tokio::time::advance(Duration::from_secs(1)).await;
    h.ask(&askers[0], tid(99), &find);
    h.reply_to(&askers[0]).await;
}

#[tokio::test(start_paused = true)]
async fn a_lookup_walks_nearest_first_and_announces_to_the_nodes_that_gave_tokens() {
    let mut h = harness().await;
    let info_hash = Id20::new(id(&[0xf0], 0));
    // `far_a` and `far_b` are in the table; `near` is named by `far_a`'s
    // reply and nearer the info hash.
    let far_a = node_with_id(id(&[0xc0], 1), 9000, 1);
    let far_b = node_with_id(id(&[0x80], 2), 9100, 2);
    let near = node_with_id(id(&[0xf1], 3), 9200, 3);
    h.enter(&far_a, 1).await;
    h.enter(&far_b, 2).await;

    let (found, found_rx) = oneshot::channel();
    let _queued = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash,
        announce: true,
        holding: Some(holding(Holds {
            finished: true,
            seed: true,
        })),
        found,
    });
    let sent = h.query_to(&far_a).await;
    let message = decoded(&sent);
    let Body::Query { from, query } = message.body else {
        panic!("not a query");
    };
    assert_eq!(from, h.own.id);
    assert_eq!(
        query,
        Query::GetPeers {
            info_hash,
            noseed: true
        }
    );
    let t1 = message.tid.to_vec();
    h.answer(
        &far_a,
        &t1,
        &Answer::Nodes {
            token: Some(b"token-a!"),
            nodes: &[near],
        },
    );
    let sent = h.query_to(&near).await;
    let t2 = decoded(&sent).tid.to_vec();
    let p1 = DestHash::new([0x31; 32]);
    let p2 = DestHash::new([0x32; 32]);
    h.answer(
        &near,
        &t2,
        &Answer::Peers {
            token: b"token-n!",
            values: &[p1, p2, h.own.hash],
        },
    );
    let found = found_rx.await.unwrap();
    assert_eq!(found.peers, vec![p1, p2]);
    assert_eq!(found.outcome, Outcome::Answered);

    // Announces: raw, to the port after each query port, nearest first,
    // with the token each gave, as a seed.
    for (to, token) in [(&near, b"token-n!"), (&far_a, b"token-a!")] {
        let sent = h.far.next().await;
        assert_eq!(sent.to, to.hash);
        assert_eq!(sent.protocol(), 18);
        assert_eq!(sent.from_port, PORT);
        assert_eq!(sent.to_port, to.port.get() + 1);
        let Body::Query { query, .. } = decoded(&sent).body else {
            panic!("not a query");
        };
        assert_eq!(
            query,
            Query::AnnouncePeer {
                info_hash,
                token: &token[..],
                seed: true
            }
        );
    }
    assert!(h.far.try_next().is_none());
    let stats = h.node.counted();
    assert_eq!(stats.sent(Method::GetPeers), 2);
    assert_eq!(stats.answered(Method::GetPeers), 2);
    assert_eq!(stats.sent(Method::AnnouncePeer), 2);
    assert_eq!(stats.lookups, 1);
    assert_eq!(stats.peers_found, 2);
    // `near` answered: it is in the table now.
    assert_eq!(stats.nodes, 3);
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_query_moves_the_walk_on_after_its_wait() {
    let mut h = harness().await;
    let info_hash = Id20::new(id(&[0xf0], 0));
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    let b = node_with_id(id(&[0x80], 2), 9100, 2);
    h.enter(&a, 1).await;
    h.enter(&b, 2).await;
    let (found, found_rx) = oneshot::channel();
    let _queued = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash,
        announce: false,
        holding: None,
        found,
    });
    let started = Instant::now();
    h.query_to(&a).await;
    let sent = h.query_to(&b).await;
    assert_eq!(Instant::now() - started, GET_PEERS_WAIT);
    let t = decoded(&sent).tid.to_vec();
    h.answer(
        &b,
        &t,
        &Answer::Nodes {
            token: Some(b"token-b!"),
            nodes: &[],
        },
    );
    let found = found_rx.await.unwrap();
    assert!(found.peers.is_empty());
    assert_eq!(found.outcome, Outcome::Answered);
    // No announce was asked for.
    assert!(h.far.try_next().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_lookup_on_an_empty_table_finds_nothing_and_sends_nothing() {
    let mut h = harness().await;
    let (found, found_rx) = oneshot::channel();
    let _queued = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash: Id20::new([1; 20]),
        announce: true,
        holding: None,
        found,
    });
    assert_eq!(found_rx.await.unwrap(), Found::default());
    assert!(h.far.try_next().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_named_node_is_pinged_and_entered_only_on_a_reply_its_id_binds() {
    let mut h = harness().await;
    let peer = node_with_id(id(&[0x80], 1), 9000, 1);
    let impostor = node_with_id(id(&[0x40], 2), 9000, 2);
    h.node.ping(peer.hash, peer.port);
    let sent = h.query_to(&peer).await;
    let message = decoded(&sent);
    assert!(matches!(
        message.body,
        Body::Query {
            query: Query::Ping,
            ..
        }
    ));
    let t = message.tid.to_vec();
    h.answer(&impostor, &t, &Answer::Pong);
    let pong = codec::response(&t, &peer.id, &Answer::Pong);
    h.far.deliver(peer.hash, 9000, Carry::Raw, &pong);
    // A barrier: the replies before it were read.
    let other = node_with_id(id(&[0x20], 3), 9000, 3);
    h.enter(&other, 5).await;
    let stats = h.node.counted();
    assert_eq!(stats.dropped(Dropped::WrongNode), 1);
    assert_eq!(stats.answered(Method::Ping), 1);
    assert_eq!(stats.nodes, 2);
}

#[tokio::test(start_paused = true)]
async fn the_first_explore_looks_up_our_own_id_after_90_s() {
    let mut h = harness().await;
    let started = Instant::now();
    let peer = node_with_id(id(&[0x80], 1), 9000, 1);
    h.enter(&peer, 1).await;
    let sent = h.query_to(&peer).await;
    assert_eq!(Instant::now() - started, FIRST_EXPLORE);
    let Body::Query { query, .. } = decoded(&sent).body else {
        panic!("not a query");
    };
    assert_eq!(
        query,
        Query::FindNode {
            target: *h.own.id.as_bytes()
        }
    );
}

#[tokio::test(start_paused = true)]
async fn dropping_the_handle_unbinds_the_ports() {
    let Harness { mut far, node, .. } = harness().await;
    drop(node);
    while far.bound().is_some() {
        tokio::task::yield_now().await;
    }
    assert!(far.try_next().is_none());
}

// Nothing is allocated up front: a fresh node holds no room. What nodes
// send it grows its state, and once every node, token, stored peer and
// failure has expired the node holds no room again: the room the table,
// tokens, store, limiter and pending queries took is given back.
#[tokio::test(start_paused = true)]
async fn memory_grows_with_use_and_is_given_back_at_idle() {
    let mut h = harness().await;
    assert_eq!(h.node.held().await, 0);

    for n in 1..=64u8 {
        let peer = node_with_id(id(&[n.wrapping_mul(37)], n), 9000 + u16::from(n), n);
        let info_hash = Id20::new([n; 20]);
        let get = Ask::GetPeers {
            info_hash: &info_hash,
            noseed: false,
        };
        h.ask(&peer, tid(n), &get);
        let sent = h.reply_to(&peer).await;
        let token = response(&sent).token.unwrap().to_vec();
        let announce = codec::query(
            &tid(n),
            &peer.id,
            &Ask::AnnouncePeer {
                info_hash: &info_hash,
                token: &token,
                seed: false,
            },
        );
        h.far
            .deliver(peer.hash, peer.port.get(), Carry::Raw, &announce);
        h.reply_to(&peer).await;
        // The reply budget refills: 8 nodes' replies a second.
        if n % 8 == 0 {
            tokio::time::advance(Duration::from_secs(1)).await;
        }
    }
    let grown = h.node.held().await;
    assert!(grown > 0);
    assert!(h.node.counted().nodes > 0);

    // Idle past the longest lifetime: stored peers (3 h), then failures
    // the unanswered explores left (67 min after the last).
    let idle = crate::i2p::dht::store::PEER_LIFETIME + table::FAILED_FOR + CLEAN_EVERY * 2;
    let mut waited = Duration::ZERO;
    while waited < idle {
        tokio::time::advance(CLEAN_EVERY).await;
        waited += CLEAN_EVERY;
    }
    while h.node.held().await != 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(h.node.counted().nodes, 0);
}

// A get_peers whose token, or whose place in the stored peers, the random
// source cannot draw is not answered: no reply goes with a fixed token or
// a fixed place in its stead.
#[tokio::test(start_paused = true)]
async fn a_get_peers_the_random_source_fails_is_not_answered() {
    let (random, fail) = failing_when_set();
    let mut h = harness_with(random).await;
    let a = node_with_id(id(&[0x80], 1), 9000, 1);
    let b = node_with_id(id(&[0x40], 2), 9100, 2);
    h.enter(&a, 1).await;
    fail.store(true, Ordering::Relaxed);
    let info_hash = Id20::new([0x55; 20]);
    let get = Ask::GetPeers {
        info_hash: &info_hash,
        noseed: false,
    };
    h.ask(&a, tid(2), &get);
    // A barrier: a ping needs no draw, and is answered after the get_peers
    // was read.
    h.enter(&b, 3).await;
    assert_eq!(h.node.counted().dropped(Dropped::Random), 1);
    assert_eq!(h.node.counted().asked(Method::GetPeers), 1);
    assert!(h.far.try_next().is_none());
}

// A lookup whose transaction id the random source cannot draw ends as
// failed: no node is asked, and nothing is announced.
#[tokio::test(start_paused = true)]
async fn a_lookup_the_random_source_fails_ends_failed_and_sends_nothing() {
    let (random, fail) = failing_when_set();
    let mut h = harness_with(random).await;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    fail.store(true, Ordering::Relaxed);
    let (found, found_rx) = oneshot::channel();
    let _queued = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash: Id20::new(id(&[0xf0], 0)),
        announce: true,
        holding: None,
        found,
    });
    let found = found_rx.await.unwrap();
    assert_eq!(found.outcome, Outcome::RandomFailed);
    assert!(found.peers.is_empty());
    assert_eq!(h.node.counted().dropped(Dropped::Random), 1);
    assert_eq!(h.node.counted().sent(Method::GetPeers), 0);
    assert!(h.far.try_next().is_none());
}

// A query the leg did not send leaves its node to be asked: the walk asks
// no one else meanwhile, and asks it again once a query's wait passed. The
// node, once sends recover, takes one get_peers; the farther one none.
#[tokio::test(start_paused = true)]
async fn a_query_the_leg_did_not_send_is_sent_to_the_same_node_once_it_can() {
    let mut h = harness().await;
    let near = node_with_id(id(&[0xc0], 1), 9000, 1);
    let far = node_with_id(id(&[0x40], 2), 9100, 2);
    h.enter(&near, 1).await;
    h.enter(&far, 2).await;
    h.far.refuse_sends(Some(Fault::NotReady));
    let info_hash = Id20::new(id(&[0xf0], 0));
    let (found, found_rx) = oneshot::channel();
    let _queued = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash,
        announce: false,
        holding: None,
        found,
    });
    let refused = h.far.next_refused().await;
    assert_eq!(refused.to, near.hash);
    let refused_at = Instant::now();
    h.far.refuse_sends(None);

    let sent = h.query_to(&near).await;
    assert_eq!(refused_at.elapsed(), GET_PEERS_WAIT);
    assert_eq!(asks_for(&sent), info_hash);
    h.answer(
        &near,
        decoded(&sent).tid,
        &Answer::Nodes {
            token: None,
            nodes: &[],
        },
    );
    let found = found_rx.await.unwrap();
    assert_eq!(found.outcome, Outcome::Answered);
    assert_eq!(h.node.counted().sent(Method::GetPeers), 1);
    assert!(h.far.try_next().is_none());
    assert!(h.far.try_next_refused().is_none());
}

// A leg whose sends keep failing ends the walk at its deadline as unsent,
// not unanswered: its nearest node was tried at each query's wait, never
// taken as asked, and no other was tried.
#[tokio::test(start_paused = true)]
async fn a_walk_whose_sends_keep_failing_ends_at_its_deadline_as_unsent() {
    let mut h = harness().await;
    let near = node_with_id(id(&[0xc0], 1), 9000, 1);
    let far = node_with_id(id(&[0x40], 2), 9100, 2);
    h.enter(&near, 1).await;
    h.enter(&far, 2).await;
    h.far.refuse_sends(Some(Fault::NotReady));
    let began = Instant::now();
    let (found, found_rx) = oneshot::channel();
    let _queued = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash: Id20::new(id(&[0xf0], 0)),
        announce: true,
        holding: None,
        found,
    });
    let found = found_rx.await.unwrap();
    assert_eq!(found.outcome, Outcome::Unsent);
    assert_eq!(began.elapsed(), GET_PEERS_TIME);
    // The node's own explore, begun meanwhile, met the same leg.
    let mut tries = 0;
    while let Some(refused) = h.far.try_next_refused() {
        if let Body::Query {
            query: Query::GetPeers { .. },
            ..
        } = decoded(&refused).body
        {
            assert_eq!(refused.to, near.hash);
            tries += 1;
        }
    }
    let waits = GET_PEERS_TIME.as_secs().div_ceil(GET_PEERS_WAIT.as_secs());
    assert_eq!(tries, waits);
    assert_eq!(h.node.counted().sent(Method::GetPeers), 0);
    assert!(h.far.try_next().is_none());
}

/// The info hash a get_peers `sent` asks for.
fn asks_for(sent: &SentDht) -> Id20 {
    match decoded(sent).body {
        Body::Query {
            query: Query::GetPeers { info_hash, .. },
            ..
        } => info_hash,
        other => panic!("not a get_peers: {other:?}"),
    }
}

// More torrents look up at once than may walk: the first ones walk at
// once, the rest wait their turn, and each walks as a place comes free,
// first come first served. A lookup waiting is not answered for waiting:
// its answer comes when its own walk ends, however long it waited.
#[tokio::test(start_paused = true)]
async fn lookups_past_the_walks_wait_their_turn_in_order() {
    let mut h = harness_paced(counting(), FEW).await;
    let walks = FEW.walks;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    let count = walks + 8;
    let info_hash = |n: usize| Id20::new([u8::try_from(n + 1).unwrap(); 20]);
    let mut answers = Vec::new();
    let mut places = Vec::new();
    for n in 0..count {
        let (found, answer) = oneshot::channel();
        places.push(h.node.lookup(Lookup {
            by: Announcer(0),
            info_hash: info_hash(n),
            announce: false,
            holding: None,
            found,
        }));
        answers.push(answer);
    }
    let mut asked = std::collections::VecDeque::new();
    for n in 0..walks {
        let sent = h.query_to(&a).await;
        assert_eq!(asks_for(&sent), info_hash(n));
        asked.push_back(sent);
    }
    assert!(h.far.try_next().is_none());
    for n in 0..count {
        // Time passes while the rest wait: in all, less than a query's
        // wait, so no walk moves on unanswered.
        tokio::time::advance(GET_PEERS_WAIT / 32).await;
        for waiting in &mut answers[n..] {
            assert_eq!(waiting.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        }
        let sent = asked.pop_front().unwrap();
        let peer = DestHash::new([0x30 + u8::try_from(n).unwrap(); 32]);
        h.answer(
            &a,
            decoded(&sent).tid,
            &Answer::Peers {
                token: b"token-a!",
                values: &[peer],
            },
        );
        let found = (&mut answers[n]).await.unwrap();
        assert_eq!(found.outcome, Outcome::Answered);
        assert_eq!(found.peers, vec![peer]);
        // The place it freed goes to the first still waiting.
        if n + walks < count {
            let sent = h.query_to(&a).await;
            assert_eq!(asks_for(&sent), info_hash(n + walks));
            asked.push_back(sent);
        }
    }
    assert!(h.far.try_next().is_none());
    assert_eq!(h.node.counted().lookups, count as u64);
    drop(places);
}

// A lookup whose asker went before its turn is taken out of the queue: it
// never walks, and the next one waiting walks in its place.
#[tokio::test(start_paused = true)]
async fn a_lookup_whose_asker_went_leaves_the_queue() {
    let mut h = harness_paced(counting(), FEW).await;
    let walks = FEW.walks;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    let info_hash = |n: usize| Id20::new([u8::try_from(n + 1).unwrap(); 20]);
    let mut kept = Vec::new();
    let mut gone = None;
    for n in 0..walks + 2 {
        let (found, answer) = oneshot::channel();
        let place = h.node.lookup(Lookup {
            by: Announcer(0),
            info_hash: info_hash(n),
            announce: false,
            holding: None,
            found,
        });
        match n == walks {
            true => gone = Some((place, answer)),
            false => kept.push((place, answer)),
        }
    }
    let mut first = None;
    for n in 0..walks {
        let sent = h.query_to(&a).await;
        assert_eq!(asks_for(&sent), info_hash(n));
        first.get_or_insert(sent);
    }
    drop(gone);
    let sent = first.unwrap();
    h.answer(
        &a,
        decoded(&sent).tid,
        &Answer::Peers {
            token: b"token-a!",
            values: &[DestHash::new([0x31; 32])],
        },
    );
    let next = h.query_to(&a).await;
    assert_eq!(asks_for(&next), info_hash(walks + 1));
    assert_eq!(h.node.counted().lookups, walks as u64 + 1);
}

// What a torrent holds is read as its walk begins, not as it queues: one
// that became a seed while it waited for a place asks for no seeds, and
// announces as a seed.
#[tokio::test(start_paused = true)]
async fn a_lookup_reads_what_its_torrent_holds_as_its_walk_begins() {
    let mut h = harness_paced(counting(), FEW).await;
    let walks = FEW.walks;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    let info_hash = |n: usize| Id20::new([u8::try_from(n + 1).unwrap(); 20]);
    let mut walking = Vec::new();
    for n in 0..walks {
        let (found, answer) = oneshot::channel();
        let place = h.node.lookup(Lookup {
            by: Announcer(0),
            info_hash: info_hash(n),
            announce: false,
            holding: None,
            found,
        });
        walking.push((place, answer));
    }
    let seed = Arc::new(AtomicBool::new(false));
    let reads: Holding = {
        let seed = Arc::clone(&seed);
        Arc::new(move || {
            let seed = seed.load(Ordering::Relaxed);
            Holds {
                finished: seed,
                seed,
            }
        })
    };
    let (found, _answer) = oneshot::channel();
    let _waiting = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash: info_hash(walks),
        announce: true,
        holding: Some(reads),
        found,
    });
    let mut first = None;
    for n in 0..walks {
        let sent = h.query_to(&a).await;
        assert_eq!(asks_for(&sent), info_hash(n));
        first.get_or_insert(sent);
    }
    // It becomes a seed while it waits; the first walk then ends.
    seed.store(true, Ordering::Relaxed);
    let peers = Answer::Peers {
        token: b"token-a!",
        values: &[DestHash::new([0x31; 32])],
    };
    h.answer(&a, decoded(&first.unwrap()).tid, &peers);
    let next = h.query_to(&a).await;
    let Body::Query { query, .. } = decoded(&next).body else {
        panic!("not a query");
    };
    assert_eq!(
        query,
        Query::GetPeers {
            info_hash: info_hash(walks),
            noseed: true
        }
    );
    h.answer(&a, decoded(&next).tid, &peers);
    let announce = h.far.next().await;
    assert_eq!(announce.protocol(), 18);
    let Body::Query { query, .. } = decoded(&announce).body else {
        panic!("not a query");
    };
    assert_eq!(
        query,
        Query::AnnouncePeer {
            info_hash: info_hash(walks),
            token: b"token-a!",
            seed: true
        }
    );
    drop(walking);
}

// A torrent that becomes a seed while its walk runs announces as one: it
// asked as a leecher (noseed=0), and holds every piece as the announce
// goes out (i2psnark's announce_peer carries the flag, KRPC.java:791).
#[tokio::test(start_paused = true)]
async fn a_torrent_that_became_a_seed_during_its_walk_announces_as_one() {
    let mut h = harness().await;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    let info_hash = Id20::new(id(&[0xf0], 0));
    let seed = Arc::new(AtomicBool::new(false));
    let reads: Holding = {
        let seed = Arc::clone(&seed);
        Arc::new(move || {
            let seed = seed.load(Ordering::Relaxed);
            Holds {
                finished: seed,
                seed,
            }
        })
    };
    let (found, found_rx) = oneshot::channel();
    let _queued = h.node.lookup(Lookup {
        by: Announcer(0),
        info_hash,
        announce: true,
        holding: Some(reads),
        found,
    });
    let sent = h.query_to(&a).await;
    let Body::Query { query, .. } = decoded(&sent).body else {
        panic!("not a query");
    };
    assert_eq!(
        query,
        Query::GetPeers {
            info_hash,
            noseed: false
        }
    );
    seed.store(true, Ordering::Relaxed);
    h.answer(
        &a,
        decoded(&sent).tid,
        &Answer::Nodes {
            token: Some(b"token-a!"),
            nodes: &[],
        },
    );
    assert_eq!(found_rx.await.unwrap().outcome, Outcome::Answered);
    let announce = h.reply_to(&a).await;
    let Body::Query { query, .. } = decoded(&announce).body else {
        panic!("not a query");
    };
    assert_eq!(
        query,
        Query::AnnouncePeer {
            info_hash,
            token: b"token-a!",
            seed: true
        }
    );
}

// The sizing: every one of 10,000 torrents begins its walk within the
// least of its intervals, 880 s, and the caps never hold back a start the pace
// allows, so a walk always finds a query place.
#[test]
fn the_pace_begins_ten_thousand_walks_within_the_interval() {
    assert_eq!(START_EVERY, Duration::from_millis(88));
    assert!(START_EVERY * TORRENTS <= AGAIN);
    // Walks begun within a walk's longest, 325 s.
    assert_eq!(WALK_LONGEST, Duration::from_secs(325));
    assert_eq!(WALKS, 16 + 3694);
    assert!(START_EVERY * u32::try_from(WALKS).unwrap() >= WALK_LONGEST);
    // Announces of walks ended within an announce's 75 s wait.
    assert_eq!(ANNOUNCES, 4 * (16 + 4546));
    assert_eq!(PENDING, WALKS + 1 + PINGS + ANNOUNCES);
    // A torrent waiting holds one queue entry, whatever the pace.
    assert_eq!(std::mem::size_of::<(u64, Lookup)>(), 64);
}

// Walks begin 16 at once, then one each 88 ms: the 17th and 18th torrent
// ask their first node a pace apart, and none sooner.
#[tokio::test(start_paused = true)]
async fn walks_past_the_burst_begin_one_each_start_every() {
    let mut h = harness().await;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    let info_hash = |n: usize| Id20::new([u8::try_from(n + 1).unwrap(); 20]);
    let burst = usize::try_from(BURST).unwrap();
    let mut places = Vec::new();
    for n in 0..burst + 2 {
        let (found, answer) = oneshot::channel();
        let place = h.node.lookup(Lookup {
            by: Announcer(0),
            info_hash: info_hash(n),
            announce: false,
            holding: None,
            found,
        });
        places.push((place, answer));
    }
    let began = Instant::now();
    for n in 0..burst {
        let sent = h.query_to(&a).await;
        assert_eq!(asks_for(&sent), info_hash(n));
    }
    assert_eq!(Instant::now(), began);
    assert!(h.far.try_next().is_none());
    for n in burst..burst + 2 {
        let sent = h.query_to(&a).await;
        assert_eq!(asks_for(&sent), info_hash(n));
        let paces = u32::try_from(n + 1 - burst).unwrap();
        assert_eq!(Instant::now() - began, START_EVERY * paces);
    }
    drop(places);
}

mod kept;

// i2psnark sends its answers and announces raw without its lease set, so
// the router names no sender for them: an answer is matched by its
// transaction and an announce by its token, as when a sender is named.
#[tokio::test(start_paused = true)]
async fn raw_datagrams_whose_garlic_named_no_sender_are_answers_and_announces() {
    let mut h = harness().await;
    let peer = node_with_id(id(&[0x80], 1), 9000, 1);
    h.node.ping(peer.hash, peer.port);
    let sent = h.query_to(&peer).await;
    let t = decoded(&sent).tid.to_vec();
    let pong = codec::response(&t, &peer.id, &Answer::Pong);
    h.far.deliver_from(Origin::Unnamed, 9000, Carry::Raw, &pong);

    let info_hash = Id20::new([0x55; 20]);
    let get = Ask::GetPeers {
        info_hash: &info_hash,
        noseed: false,
    };
    h.ask(&peer, tid(1), &get);
    let sent = h.reply_to(&peer).await;
    let token = response(&sent).token.unwrap().to_vec();
    let announce = codec::query(
        &tid(2),
        &peer.id,
        &Ask::AnnouncePeer {
            info_hash: &info_hash,
            token: &token,
            seed: false,
        },
    );
    h.far
        .deliver_from(Origin::Unnamed, 9000, Carry::Raw, &announce);
    let sent = h.reply_to(&peer).await;
    assert_eq!(response(&sent).from, h.own.id);
    let stats = h.node.counted();
    assert_eq!(stats.answered(Method::Ping), 1);
    assert_eq!(stats.nodes, 1);

    let other = node_with_id(id(&[0x40], 2), 9100, 2);
    h.ask(&other, tid(3), &get);
    let sent = h.reply_to(&other).await;
    assert_eq!(response(&sent).values, vec![peer.hash]);
}
