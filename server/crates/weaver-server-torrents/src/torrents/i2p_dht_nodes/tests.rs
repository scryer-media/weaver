// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_torrent::I2P_DHT_SAVED_FOR;

fn route(key: &str) -> RouteKey {
    weaver_json::from_value(weaver_json::Value::String(key.to_owned())).unwrap()
}

const ROUTE: &str = "0123456789abcdef";
const OTHER: &str = "fedcba9876543210";
const NOW: UnixSeconds = UnixSeconds(1_000_000);

fn store(db: &Database, key: &str) -> SqlI2pDhtNodes {
    SqlI2pDhtNodes::new(db, route(key)).unwrap()
}

/// A node numbered `n`, heard `ago` before the save.
fn node(n: u16, ago: u64) -> I2pDhtSavedNode {
    let [high, low] = n.to_be_bytes();
    let mut id = [0x11; 20];
    id[..2].copy_from_slice(&[high, low]);
    let mut destination = [0xd5; 32];
    destination[..2].copy_from_slice(&[high, low]);
    I2pDhtSavedNode {
        id,
        destination,
        port: 7000 + n,
        heard_ago: Duration::from_secs(ago),
    }
}

fn upsert(nodes: Vec<I2pDhtSavedNode>) -> I2pDhtNodesDelta {
    I2pDhtNodesDelta {
        upsert: nodes,
        ..I2pDhtNodesDelta::default()
    }
}

fn ids(loaded: &I2pDhtLoaded) -> Vec<[u8; 20]> {
    loaded.nodes.iter().map(|node| node.id).collect()
}

#[tokio::test]
async fn saved_nodes_load_back_newest_first_with_their_age() {
    let db = Database::open_in_memory().unwrap();
    let kept = store(&db, ROUTE);
    kept.save_at(upsert(vec![node(1, 300), node(2, 10)]), NOW)
        .await
        .unwrap();
    let loaded = kept.load_at(UnixSeconds(NOW.0 + 5)).await.unwrap();
    assert_eq!(
        loaded.nodes,
        vec![
            I2pDhtSavedNode {
                heard_ago: Duration::from_secs(15),
                ..node(2, 10)
            },
            I2pDhtSavedNode {
                heard_ago: Duration::from_secs(305),
                ..node(1, 300)
            },
        ]
    );
    assert!(loaded.unreadable.is_empty());
    // Another route's table is its own.
    assert!(
        store(&db, OTHER)
            .load_at(NOW)
            .await
            .unwrap()
            .nodes
            .is_empty()
    );
    // A node heard again is renewed in place.
    kept.save_at(upsert(vec![node(1, 0)]), UnixSeconds(NOW.0 + 100))
        .await
        .unwrap();
    let loaded = kept.load_at(UnixSeconds(NOW.0 + 100)).await.unwrap();
    assert_eq!(ids(&loaded), vec![node(1, 0).id, node(2, 0).id]);
    assert_eq!(loaded.nodes[0].heard_ago, Duration::ZERO);
}

#[tokio::test]
async fn a_save_drops_the_rows_it_names_those_past_the_age_and_those_past_the_cap() {
    let db = Database::open_in_memory().unwrap();
    let kept = store(&db, ROUTE);
    kept.save_at(upsert(vec![node(1, 10), node(2, 20), node(3, 4000)]), NOW)
        .await
        .unwrap();
    // Dropped by name.
    let delta = I2pDhtNodesDelta {
        remove: vec![I2pDhtSavedId(node(2, 0).id)],
        ..I2pDhtNodesDelta::default()
    };
    kept.save_at(delta, NOW).await.unwrap();
    assert_eq!(
        ids(&kept.load_at(NOW).await.unwrap()),
        vec![node(1, 0).id, node(3, 0).id]
    );
    // Dropped by age: node 3 was last heard more than an hour before.
    let delta = I2pDhtNodesDelta {
        upsert: vec![node(4, 5)],
        prune_after: Some(I2P_DHT_SAVED_FOR),
        ..I2pDhtNodesDelta::default()
    };
    kept.save_at(delta, NOW).await.unwrap();
    assert_eq!(
        ids(&kept.load_at(NOW).await.unwrap()),
        vec![node(4, 0).id, node(1, 0).id]
    );
    // Past the cap, the least recently heard go: two saves of nodes older
    // than those held.
    let count = u16::try_from(I2P_DHT_MAX_SAVED_NODES).unwrap();
    let older: Vec<_> = (100..100 + count)
        .map(|n| node(n, 1000 + u64::from(n)))
        .collect();
    kept.save_at(upsert(older), NOW).await.unwrap();
    let loaded = kept.load_at(NOW).await.unwrap();
    assert_eq!(loaded.nodes.len(), I2P_DHT_MAX_SAVED_NODES);
    assert_eq!(&ids(&loaded)[..2], &[node(4, 0).id, node(1, 0).id]);
    // The two oldest of those saved went.
    let oldest = node(100 + count - 1, 0).id;
    assert!(!ids(&loaded).contains(&oldest));
    assert!(!ids(&loaded).contains(&node(100 + count - 2, 0).id));
}

#[tokio::test]
async fn the_load_is_one_statement_on_the_routes_index() {
    let db = Database::open_in_memory().unwrap();
    let plan = Sql::fetch_all(
        db.datastore().read_exec(),
        &format!("EXPLAIN QUERY PLAN {LOAD}"),
        &[Arg::Text(ROUTE.to_owned()), Arg::I64(799)],
    )
    .await
    .unwrap();
    let steps: Vec<String> = plan.iter().map(|row| row.text("detail").unwrap()).collect();
    assert!(
        steps
            .iter()
            .any(|step| step.contains("USING INDEX idx_i2p_dht_node_heard (route_key=?)")),
        "{steps:?}"
    );
    assert!(
        !steps.iter().any(|step| step.contains("TEMP B-TREE")),
        "{steps:?}"
    );
}

#[tokio::test]
async fn a_routes_rows_go_with_the_route() {
    let db = Database::open_in_memory().unwrap();
    store(&db, ROUTE)
        .save_at(upsert(vec![node(1, 0)]), NOW)
        .await
        .unwrap();
    store(&db, OTHER)
        .save_at(upsert(vec![node(2, 0)]), NOW)
        .await
        .unwrap();
    forget_routes(&db.datastore(), &[route(OTHER)].into())
        .await
        .unwrap();
    assert!(
        store(&db, ROUTE)
            .load_at(NOW)
            .await
            .unwrap()
            .nodes
            .is_empty()
    );
    assert_eq!(store(&db, OTHER).load_at(NOW).await.unwrap().nodes.len(), 1);
    forget_route(&db.datastore(), &route(OTHER)).await.unwrap();
    assert!(
        store(&db, OTHER)
            .load_at(NOW)
            .await
            .unwrap()
            .nodes
            .is_empty()
    );
}

#[tokio::test]
async fn a_destination_is_sealed_bound_to_its_row_and_never_shown() {
    let db = Database::open_in_memory().unwrap();
    let kept = store(&db, ROUTE);
    let saved = node(1, 0);
    kept.save_at(upsert(vec![saved]), NOW).await.unwrap();
    let rows = Sql::fetch_all(
        db.datastore().read_exec(),
        "SELECT sealed_destination FROM i2p_dht_node",
        &[],
    )
    .await
    .unwrap();
    let sealed = rows[0].bytes("sealed_destination").unwrap();
    assert_eq!(sealed.len(), SEALED_LEN);
    assert!(!sealed.windows(32).any(|window| window == saved.destination));
    // Neither the node nor the store shows it.
    let shown = format!("{saved:?} {kept:?} {:?}", kept.load_at(NOW).await.unwrap());
    let hex: String = saved
        .destination
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert!(!shown.contains(&hex) && !shown.contains("213"), "{shown}");
    // A row moved to another node's id does not open: it reads as
    // unreadable, by its id, and nothing else.
    Sql::execute(
        db.datastore().write_exec(),
        "UPDATE i2p_dht_node SET node_id = {}",
        &[Arg::Bytes(node(2, 0).id.to_vec())],
    )
    .await
    .unwrap();
    let loaded = kept.load_at(NOW).await.unwrap();
    assert!(loaded.nodes.is_empty());
    assert_eq!(loaded.unreadable, vec![I2pDhtSavedId(node(2, 0).id)]);
}
