// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Each test reads the datagrams the far node would take: to which
//! destination and port, from which port, as protocol 17 or 18.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::*;
use crate::i2p::dht::codec::Message;
use crate::i2p::dht::id::testing::node_with_id;
use crate::i2p::dht::wire::{DhtDatagrams, LegDht};
use crate::i2p::fake::{FakeDht, FakeI2p, SentDht};

const PORT: u16 = 7000;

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
    let endpoint = FakeI2p::default().endpoint(1);
    let far = endpoint.dht();
    let own = node_with_id(id(&[0x00], 0x00), PORT, 0xee);
    let leg = LegDht::new(Arc::clone(&endpoint) as Arc<dyn crate::network::I2pLeg>);
    let ports = leg.bind(own.port).await.unwrap();
    assert_eq!(far.bound(), Some(PORT));
    let node = start(ports, own, random);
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
    let stats = h.node.stats();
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
    let stats = h.node.stats();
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
        h.enter(peer, n as u8).await;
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
    assert_eq!(h.node.stats().dropped(Dropped::UnknownToken), 2);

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
    assert_eq!(h.node.stats().dropped(Dropped::Limited), 11);
    assert!(h.far.try_next().is_none());
}

#[tokio::test(start_paused = true)]
async fn replies_stop_when_their_budget_is_spent_and_resume_as_it_refills() {
    let mut h = harness().await;
    let askers: Vec<_> = (1..=8u8)
        .map(|n| node_with_id(id(&[0x80 | n], n), 9000, n))
        .collect();
    for (n, asker) in askers.iter().enumerate() {
        h.enter(asker, n as u8).await;
    }
    // Each reply names 7 nodes: some 450 bytes.
    let target = id(&[0x80], 0);
    let find = Ask::FindNode { target: &target };
    for round in 0..5 {
        for (n, asker) in askers.iter().enumerate() {
            h.ask(asker, tid(10 + round * 8 + n as u8), &find);
        }
    }
    let asked = 5 * askers.len() as u64;
    let (mut answered, mut bytes) = (0, 0);
    while answered + h.node.stats().dropped(Dropped::Quota) < asked {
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
    assert!(h.node.stats().dropped(Dropped::Quota) > 0);
    // One reply may take the budget below zero, as in libtorrent.
    assert!(bytes < DHT_UPLOAD_RATE_LIMIT as usize + 500, "{bytes}");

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
        info_hash,
        noseed: true,
        announce: Some(true),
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
    let stats = h.node.stats();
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
        info_hash,
        noseed: false,
        announce: None,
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
        info_hash: Id20::new([1; 20]),
        noseed: false,
        announce: Some(false),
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
    let stats = h.node.stats();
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
    assert!(h.node.stats().nodes > 0);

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
    assert_eq!(h.node.stats().nodes, 0);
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
    assert_eq!(h.node.stats().dropped(Dropped::Random), 1);
    assert_eq!(h.node.stats().asked(Method::GetPeers), 1);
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
        info_hash: Id20::new(id(&[0xf0], 0)),
        noseed: false,
        announce: Some(false),
        found,
    });
    let found = found_rx.await.unwrap();
    assert_eq!(found.outcome, Outcome::RandomFailed);
    assert!(found.peers.is_empty());
    assert_eq!(h.node.stats().dropped(Dropped::Random), 1);
    assert_eq!(h.node.stats().sent(Method::GetPeers), 0);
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

// More torrents look up at once than may walk: the first WALKS walk at
// once, the rest wait their turn, and each walks as a place comes free,
// first come first served. A lookup waiting is not answered for waiting:
// its answer comes when its own walk ends, however long it waited.
#[tokio::test(start_paused = true)]
async fn lookups_past_the_walks_wait_their_turn_in_order() {
    let mut h = harness().await;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    let count = WALKS + 8;
    let info_hash = |n: usize| Id20::new([u8::try_from(n + 1).unwrap(); 20]);
    let mut answers = Vec::new();
    let mut places = Vec::new();
    for n in 0..count {
        let (found, answer) = oneshot::channel();
        places.push(h.node.lookup(Lookup {
            info_hash: info_hash(n),
            noseed: false,
            announce: None,
            found,
        }));
        answers.push(answer);
    }
    let mut asked = std::collections::VecDeque::new();
    for n in 0..WALKS {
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
            &decoded(&sent).tid.to_vec(),
            &Answer::Peers {
                token: b"token-a!",
                values: &[peer],
            },
        );
        let found = (&mut answers[n]).await.unwrap();
        assert_eq!(found.outcome, Outcome::Answered);
        assert_eq!(found.peers, vec![peer]);
        // The place it freed goes to the first still waiting.
        if n + WALKS < count {
            let sent = h.query_to(&a).await;
            assert_eq!(asks_for(&sent), info_hash(n + WALKS));
            asked.push_back(sent);
        }
    }
    assert!(h.far.try_next().is_none());
    assert_eq!(h.node.stats().lookups, count as u64);
    drop(places);
}

// A lookup whose asker went before its turn is taken out of the queue: it
// never walks, and the next one waiting walks in its place.
#[tokio::test(start_paused = true)]
async fn a_lookup_whose_asker_went_leaves_the_queue() {
    let mut h = harness().await;
    let a = node_with_id(id(&[0xc0], 1), 9000, 1);
    h.enter(&a, 1).await;
    let info_hash = |n: usize| Id20::new([u8::try_from(n + 1).unwrap(); 20]);
    let mut kept = Vec::new();
    let mut gone = None;
    for n in 0..WALKS + 2 {
        let (found, answer) = oneshot::channel();
        let place = h.node.lookup(Lookup {
            info_hash: info_hash(n),
            noseed: false,
            announce: None,
            found,
        });
        match n == WALKS {
            true => gone = Some((place, answer)),
            false => kept.push((place, answer)),
        }
    }
    let mut first = None;
    for n in 0..WALKS {
        let sent = h.query_to(&a).await;
        assert_eq!(asks_for(&sent), info_hash(n));
        first.get_or_insert(sent);
    }
    drop(gone);
    let sent = first.unwrap();
    h.answer(
        &a,
        &decoded(&sent).tid.to_vec(),
        &Answer::Peers {
            token: b"token-a!",
            values: &[DestHash::new([0x31; 32])],
        },
    );
    let next = h.query_to(&a).await;
    assert_eq!(asks_for(&next), info_hash(WALKS + 1));
    assert_eq!(h.node.stats().lookups, WALKS as u64 + 1);
}
