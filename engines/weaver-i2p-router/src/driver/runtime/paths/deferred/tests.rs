// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn rotating_full_lanes_retains_only_the_reserved_fifo_slots() {
    let now = Instant::now();
    let budget = Budget::new(64).unwrap();
    let mut q = Deferred::default();
    for index in 0..CAPACITY {
        let peer = RouterHash::new([index as u8; 32]);
        q.retry(&budget, peer, true, now).unwrap();
        while q.append(&budget, peer, false).is_ok_and(|v| v.is_none()) {}
        q.retain(&budget, |keep| *keep);
        let slots: usize = q.lanes.values().map(|lane| lane.packets.capacity()).sum();
        assert!(slots <= crate::address::FIFO_SLACK * q.len);
    }
    assert!(q.full());
    for _ in 0..CAPACITY {
        assert!(q.next(&budget, now).unwrap().1);
    }
    assert!(q.next(&budget, now).is_none());
}

#[test]
fn blocked_hops_preserve_order_without_parking_other_hops() {
    let now = Instant::now();
    let later = now + std::time::Duration::from_secs(1);
    let [a, b] = [1, 2].map(|v| RouterHash::new([v; 32]));
    let budget = Budget::new(64).unwrap();
    let mut q = Deferred::default();
    q.retry(&budget, a, 1, later).unwrap();
    assert_eq!(q.append(&budget, a, 2), Ok(None));
    assert_eq!(q.append(&budget, b, 3), Ok(Some(3)));
    q.retry(&budget, b, 3, now).unwrap();
    assert_eq!(q.next(&budget, now), Some((b, 3)));
    assert_eq!(q.next(&budget, now), None);
    assert_eq!(q.next(&budget, later), Some((a, 1)));
    q.retry(&budget, a, 1, later).unwrap();
    for n in 3..=PER_HOP {
        assert_eq!(q.append(&budget, a, n), Ok(None));
    }
    assert!(q.blocked(a));
    assert!(!q.blocked(b));
    q.connected(a, now);
    assert_eq!(q.deadline(), Some(now));
    q.retain(&budget, |&n| n <= 2);
    assert!(!q.blocked(a));
    assert_eq!(q.next(&budget, later), Some((a, 1)));
    assert_eq!(q.next(&budget, later), Some((a, 2)));
    assert_eq!(q.deadline(), None);
}

#[test]
fn every_hop_keeps_to_its_share_and_a_full_queue_refuses_new_lanes() {
    let now = Instant::now();
    let budget = Budget::new(64).unwrap();
    let mut q = Deferred::default();
    let hops: Vec<_> = (0..4).map(|v| RouterHash::new([v; 32])).collect();
    for &hop in &hops {
        q.retry(&budget, hop, 0, now).unwrap();
        for n in 1..PER_HOP {
            assert_eq!(q.append(&budget, hop, n), Ok(None));
        }
        // One hop cannot take the whole queue.
        assert_eq!(q.append(&budget, hop, PER_HOP), Err(PER_HOP));
        assert!(q.blocked(hop));
    }
    assert!(q.full());
    let fresh = RouterHash::new([9; 32]);
    assert_eq!(q.append(&budget, fresh, 7), Ok(Some(7)));
    assert_eq!(q.retry(&budget, fresh, 7, now), Err(7));
    // A head taken from a lane always goes back.
    let (hop, head) = q.next(&budget, now).unwrap();
    q.retry(&budget, hop, head, now).unwrap();
    assert!(q.full());
}

#[test]
fn the_queue_charges_its_slots_as_it_grows_and_gives_them_back() {
    let now = Instant::now();
    let budget = Budget::new(64).unwrap();
    let idle = budget.used(Class::Control);
    let mut q = Deferred::<[u8; 256]>::default();
    let hops: Vec<_> = (0..4).map(|v| RouterHash::new([v; 32])).collect();
    for &hop in &hops {
        q.retry(&budget, hop, [0; 256], now).unwrap();
        for _ in 1..PER_HOP {
            assert_eq!(q.append(&budget, hop, [1; 256]), Ok(None));
        }
    }
    assert!(q.full());
    assert_eq!(budget.used(Class::Control), idle + q.bytes());
    assert!(q.slots() * 256 <= q.bytes());
    while q.next(&budget, now).is_some() {
        assert_eq!(budget.used(Class::Control), idle + q.bytes());
    }
    assert_eq!(budget.used(Class::Control), idle);
    // Without Control bytes for its next slots the queue refuses a
    // packet, as a full one does.
    let fill = budget
        .charge(Class::Control, budget.free(Class::Control))
        .unwrap();
    assert_eq!(q.retry(&budget, hops[0], [2; 256], now), Err([2; 256]));
    drop(fill);
    q.retry(&budget, hops[0], [2; 256], now).unwrap();
    assert_eq!(budget.used(Class::Control), idle + q.bytes());
    q.retain(&budget, |_| false);
    assert_eq!(budget.used(Class::Control), idle);
}
