// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The kept table: what a node hands its store, and what it does with the
//! nodes loaded from it.

use std::collections::HashMap;

use futures::FutureExt;

use super::*;
use crate::i2p::dht::saved::{NodesDelta, SAVE_ALL_WITHIN, SAVED_FOR, SavedId, SavedNode};

/// A store holding rows by id, as the server's does, counting the saves
/// handed to it.
#[derive(Default)]
struct FakeStore {
    rows: parking_lot::Mutex<HashMap<[u8; ID_LEN], SavedNode>>,
    saves: tokio::sync::watch::Sender<Vec<NodesDelta>>,
}

impl FakeStore {
    fn saves(&self) -> usize {
        self.saves.borrow().len()
    }

    async fn until_saves(&self, n: usize) {
        let _ = self
            .saves
            .subscribe()
            .wait_for(|saves| saves.len() >= n)
            .await;
    }

    fn holds(&self, node: &CompactNode) -> bool {
        self.rows.lock().contains_key(node.id.as_bytes())
    }
}

impl I2pDhtNodeStore for FakeStore {
    fn load(&self) -> futures::future::BoxFuture<'_, Result<Loaded, NodeStoreFault>> {
        let mut nodes: Vec<SavedNode> = self.rows.lock().values().copied().collect();
        nodes.sort_by_key(|node| node.heard_ago);
        async move {
            Ok(Loaded {
                nodes,
                unreadable: Vec::new(),
            })
        }
        .boxed()
    }

    fn save(
        &self,
        delta: NodesDelta,
    ) -> futures::future::BoxFuture<'_, Result<(), NodeStoreFault>> {
        {
            let mut rows = self.rows.lock();
            for id in &delta.remove {
                rows.remove(&id.0);
            }
            for node in &delta.upsert {
                rows.insert(node.id, *node);
            }
        }
        self.saves.send_modify(|saves| saves.push(delta));
        async { Ok(()) }.boxed()
    }
}

struct Kept {
    h: Harness,
    swarm: CancellationToken,
    tasks: TaskTracker,
}

impl Kept {
    /// Stops the node as the session's swarm stops, and waits for its last
    /// save.
    async fn stop(self) {
        self.swarm.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}

async fn kept(store: &Arc<FakeStore>, loaded: Loaded) -> Kept {
    let endpoint = FakeI2p::default().endpoint(1);
    let far = endpoint.dht();
    let own = node_with_id(id(&[0x00], 0x00), PORT, 0xee);
    let leg = LegDht::new(Arc::clone(&endpoint) as Arc<dyn crate::network::I2pLeg>);
    let ports = leg.bind(own.port).await.unwrap();
    let swarm = CancellationToken::new();
    let tasks = TaskTracker::new();
    let keep = Keep {
        store: Arc::clone(store) as Arc<dyn I2pDhtNodeStore>,
        loaded: Ok(loaded),
        swarm: swarm.clone(),
        tasks: tasks.clone(),
    };
    let node = start_paced(ports, own, counting(), Pace::SIZED, Some(keep));
    Kept {
        h: Harness {
            far,
            node,
            own,
            _endpoint: endpoint,
        },
        swarm,
        tasks,
    }
}

async fn reload(store: &Arc<FakeStore>) -> Kept {
    let loaded = store.load().await.unwrap();
    kept(store, loaded).await
}

/// The next datagram to `to` of `protocol`, those to others or of the other
/// protocol (the node's own explores) passed over.
async fn next_to(h: &mut Harness, to: &CompactNode, protocol: u8) -> SentDht {
    loop {
        let sent = h.far.next().await;
        if sent.to == to.hash && sent.protocol() == protocol {
            return sent;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_saved_table_loads_into_a_new_node_by_pings_its_nodes_answer() {
    let store = Arc::new(FakeStore::default());
    let first = node_with_id(id(&[0x80], 1), 9000, 1);
    let second = node_with_id(id(&[0x40], 2), 9002, 2);
    let mut run = kept(&store, Loaded::default()).await;
    run.h.enter(&first, 1).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    run.h.enter(&second, 2).await;
    run.stop().await;
    // One save, as the node stopped, holding both.
    assert_eq!(store.saves(), 1);
    assert!(store.holds(&first) && store.holds(&second));

    let mut run = reload(&store).await;
    // Not entered on the row's word.
    assert_eq!(run.h.node.stats().nodes, 0);
    // The most recently heard is asked first, then the other.
    let ping = next_to(&mut run.h, &second, 17).await;
    assert!(matches!(
        decoded(&ping).body,
        Body::Query {
            query: Query::Ping,
            ..
        }
    ));
    let ping_first = next_to(&mut run.h, &first, 17).await;
    // The one that answers is entered; the other is not, until it does.
    run.h.answer(&second, decoded(&ping).tid, &Answer::Pong);
    let stats = run.h.node.until(|stats| stats.nodes == 1).await;
    assert_eq!(stats.answered(Method::Ping), 1);
    run.h
        .answer(&first, decoded(&ping_first).tid, &Answer::Pong);
    run.h.node.until(|stats| stats.nodes == 2).await;
}

#[tokio::test(start_paused = true)]
async fn a_loaded_row_whose_id_is_not_its_destinations_is_refused_counted_and_dropped() {
    let store = Arc::new(FakeStore::default());
    let good = node_with_id(id(&[0x80], 1), 9000, 1);
    let forged = node_with_id(id(&[0x40], 2), 9002, 2);
    let saved = |node: &CompactNode, destination: [u8; 32]| SavedNode {
        id: *node.id.as_bytes(),
        destination,
        port: node.port.get(),
        heard_ago: Duration::from_secs(60),
    };
    // The forged row names another destination than its id binds.
    let rows = [
        saved(&good, *good.hash.as_bytes()),
        saved(&forged, *good.hash.as_bytes()),
    ];
    store
        .rows
        .lock()
        .extend(rows.iter().map(|row| (row.id, *row)));
    let unreadable = SavedId([0x33; ID_LEN]);
    let mut run = kept(
        &store,
        Loaded {
            nodes: rows.to_vec(),
            unreadable: vec![unreadable],
        },
    )
    .await;
    let ping = next_to(&mut run.h, &good, 17).await;
    run.h.answer(&good, decoded(&ping).tid, &Answer::Pong);
    let stats = run.h.node.until(|stats| stats.nodes == 1).await;
    assert_eq!(stats.dropped(Dropped::SavedUnbound), 1);
    assert_eq!(stats.dropped(Dropped::SavedUnreadable), 1);
    // Only the bound node was asked: nothing else went out.
    assert!(run.h.far.try_next().is_none());
    run.stop().await;
    // Both bad rows go with the save, inside the first minutes too.
    let saves = store.saves.borrow();
    assert_eq!(saves.len(), 1);
    assert!(saves[0].remove.contains(&SavedId(*forged.id.as_bytes())));
    assert!(saves[0].remove.contains(&unreadable));
    drop(saves);
    assert!(store.holds(&good));
    assert!(!store.holds(&forged));
}

#[tokio::test(start_paused = true)]
async fn a_node_where_nothing_changed_hands_its_store_nothing() {
    let store = Arc::new(FakeStore::default());
    let run = kept(&store, Loaded::default()).await;
    // Two save times pass with nothing heard.
    tokio::time::advance(SAVE_EVERY * 2 + Duration::from_secs(1)).await;
    run.h.node.held().await;
    run.stop().await;
    assert_eq!(store.saves(), 0);
}

#[tokio::test(start_paused = true)]
async fn saves_come_at_most_every_save_interval_however_often_nodes_are_heard() {
    let store = Arc::new(FakeStore::default());
    let mut run = kept(&store, Loaded::default()).await;
    let began = Instant::now();
    let peer = node_with_id(id(&[0x80], 1), 9000, 1);
    // The peer pings every ten minutes for six hours: each is a change.
    let step = Duration::from_secs(600);
    let steps = u8::try_from((SAVE_EVERY * 2).as_secs() / step.as_secs()).unwrap();
    for n in 0..steps {
        run.h.ask(&peer, tid(n), &Ask::Ping);
        next_to(&mut run.h, &peer, 18).await;
        let elapsed = Instant::now() - began;
        let allowed = usize::try_from(elapsed.as_secs() / SAVE_EVERY.as_secs()).unwrap();
        assert!(
            store.saves() <= allowed,
            "{} saves in {elapsed:?}",
            store.saves()
        );
        tokio::time::advance(step).await;
    }
    store.until_saves(2).await;
    let saves = store.saves.borrow();
    // The first after the first minutes drops by age; each carries the peer.
    assert!(saves.iter().all(|save| save.prune_after == Some(SAVED_FOR)));
    assert!(saves.iter().all(|save| save.upsert.len() == 1));
    assert!(began + SAVE_ALL_WITHIN < Instant::now());
}
