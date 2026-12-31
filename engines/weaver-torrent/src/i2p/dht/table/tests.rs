// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use super::*;
use crate::i2p::dht::id::testing::node_with_id;

const OWN: NodeId = NodeId::new([0; ID_LEN]);

/// An id sharing exactly `shared` leading bits with [`OWN`], told apart
/// by `n` in its last byte.
fn id_at(shared: usize, n: u8) -> [u8; ID_LEN] {
    let mut id = [0; ID_LEN];
    set_bit(&mut id, shared, true);
    id[ID_LEN - 1] |= n;
    id
}

fn node_at(shared: usize, n: u8) -> CompactNode {
    node_with_id(id_at(shared, n), 6891, n)
}

#[test]
fn nodes_heard_are_entered_once_and_never_our_own() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    assert_eq!(table.buckets(), 0, "nothing is allocated up front");
    let node = node_at(0, 1);
    assert_eq!(table.heard(node, now), Heard::Added);
    assert_eq!(table.heard(node, now), Heard::Renewed);
    assert_eq!(table.len(), 1);
    assert_eq!(table.get(&node.id), Some(&node));

    let own = node_with_id([0; ID_LEN], 6891, 0);
    assert_eq!(table.heard(own, now), Heard::Refused);
    // The same id at another port binds another destination: not taken
    // over.
    let other = node_with_id(*node.id.as_bytes(), 7000, 1);
    assert_eq!(table.heard(other, now), Heard::Refused);
    assert_eq!(table.get(&node.id), Some(&node));
}

#[test]
fn a_full_bucket_keeps_live_nodes_and_gives_way_for_failed_or_quiet_ones() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    // Fill our own bucket so it splits, leaving bucket 0 (ids differing
    // in the first bit) unsplittable.
    for n in 0..8 {
        assert_eq!(table.heard(node_at(0, n), now), Heard::Added);
    }
    table.heard(node_at(5, 0), now);
    assert!(table.buckets() > 1);
    assert_eq!(table.heard(node_at(0, 8), now), Heard::Full);

    assert!(!table.failed(&node_at(0, 3).id, now));
    assert_eq!(table.heard(node_at(0, 8), now), Heard::Replaced);
    assert_eq!(table.get(&node_at(0, 3).id), None);

    let later = now + NODE_EXPIRY;
    for n in [0, 1, 2, 4, 5, 6, 8] {
        table.heard(node_at(0, n), later);
    }
    // node 7 was last heard at `now`: quiet for NODE_EXPIRY.
    assert_eq!(table.heard(node_at(0, 9), later), Heard::Replaced);
    assert_eq!(table.get(&node_at(0, 7).id), None);
    assert_eq!(table.heard(node_at(0, 10), later), Heard::Full);
}

#[test]
fn our_bucket_splits_as_it_fills() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    for shared in 0..20 {
        for n in 0..8 {
            assert_eq!(table.heard(node_at(shared, n), now), Heard::Added);
        }
    }
    assert_eq!(table.len(), 160);
    assert_eq!(table.buckets(), 20);
    for shared in 0..20 {
        assert_eq!(table.index(&id_at(shared, 0)), shared);
    }
}

#[test]
fn the_table_holds_at_most_max_nodes() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    let mut added = 0;
    for shared in 0..101 {
        for n in 0..8 {
            if table.heard(node_at(shared, n), now) == Heard::Added {
                added += 1;
            }
        }
    }
    assert_eq!(added, MAX_NODES);
    assert_eq!(table.len(), MAX_NODES);
    assert_eq!(table.nodes().count(), MAX_NODES);
}

#[test]
fn a_node_goes_on_its_third_unanswered_query_and_is_not_asked_until_heard() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    let node = node_at(0, 1);
    table.heard(node, now);
    assert!(!table.failed(&node.id, now));
    assert!(!table.failed(&node.id, now));
    assert!(table.failed(&node.id, now));
    assert!(table.is_empty());
    assert!(table.is_failed(&node.id));

    // Heard from again: forgiven.
    assert_eq!(table.heard(node, now), Heard::Added);
    assert!(!table.is_failed(&node.id));

    // An answer in between resets the count.
    table.failed(&node.id, now);
    table.failed(&node.id, now);
    table.heard(node, now);
    assert!(!table.failed(&node.id, now));
    assert!(!table.failed(&node.id, now));
    assert_eq!(table.len(), 1);
}

#[test]
fn failed_nodes_are_forgotten_after_their_time_or_past_the_bound() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    for n in 0..=FAILED_KEPT {
        let mut id = [0; ID_LEN];
        id[10..12].copy_from_slice(&u16::try_from(n).unwrap().to_be_bytes());
        table.failed.add(NodeId::new(id), now);
    }
    assert_eq!(table.failed.ids.len(), FAILED_KEPT);
    table.expire(now + FAILED_FOR);
    assert!(table.failed.ids.is_empty());
    assert!(table.failed.order.is_empty());
}

#[test]
fn quiet_nodes_expire() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    table.heard(node_at(0, 1), now);
    table.heard(node_at(1, 1), now + Duration::from_secs(60));
    table.expire(now + NODE_EXPIRY);
    assert_eq!(table.len(), 1);
    assert_eq!(table.get(&node_at(0, 1).id), None);
    table.expire(now + NODE_EXPIRY + Duration::from_secs(60));
    assert!(table.is_empty());
}

#[test]
fn closest_reads_nearest_first_without_the_one_left_out() {
    let now = Instant::now();
    let mut table = RoutingTable::new(OWN);
    for shared in 0..6 {
        for n in 0..4 {
            table.heard(node_at(shared, n), now);
        }
    }
    let target = id_at(3, 2);
    let near = table.closest(&target, 3, None);
    assert_eq!(near.len(), 3);
    assert_eq!(near[0], node_at(3, 2));
    let mut sorted = near.clone();
    sorted.sort_by_key(|n| distance(n.id.as_bytes(), &target));
    assert_eq!(near, sorted);
    for node in table.nodes() {
        if !near.contains(node) {
            assert!(
                distance(node.id.as_bytes(), &target) >= distance(near[2].id.as_bytes(), &target)
            );
        }
    }

    let without = table.closest(&target, 3, Some(&node_at(3, 2).id));
    assert!(!without.contains(&node_at(3, 2)));
    assert_eq!(without.len(), 3);
    assert_eq!(table.closest(&target, 100, None).len(), 24);
    assert!(RoutingTable::new(OWN).closest(&target, 8, None).is_empty());
}

#[test]
fn quiet_buckets_are_due_a_lookup_of_an_id_inside_them() {
    let now = Instant::now();
    let random: Random = Arc::new(|bytes: &mut [u8]| {
        bytes.fill(0xa5);
        Ok(())
    });
    let mut table = RoutingTable::new(OWN);
    for n in 0..8 {
        table.heard(node_at(0, n), now);
    }
    table.heard(node_at(2, 0), now);
    assert_eq!(table.buckets(), 2);
    assert!(table.due(now, &random).unwrap().is_empty());

    let later = now + BUCKET_REFRESH;
    table.touch(&id_at(0, 0), later);
    let due = table.due(later, &random).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(table.index(&due[0]), 1);
    assert!(shared_bits(OWN.as_bytes(), &due[0]) >= 1);
    assert!(table.due(later, &random).unwrap().is_empty());

    let failing: Random = Arc::new(|_: &mut [u8]| Err(getrandom::Error::UNEXPECTED));
    assert!(table.due(later + BUCKET_REFRESH, &failing).is_err());
}

#[test]
fn shared_bits_and_distance() {
    assert_eq!(shared_bits(&[0; ID_LEN], &[0; ID_LEN]), BITS);
    assert_eq!(shared_bits(&[0; ID_LEN], &id_at(0, 0)), 0);
    assert_eq!(shared_bits(&[0; ID_LEN], &id_at(13, 0)), 13);
    let mut far = [0; ID_LEN];
    far[0] = 0x80;
    assert!(distance(&[0; ID_LEN], &far) > distance(&[0; ID_LEN], &id_at(1, 0)));
}
