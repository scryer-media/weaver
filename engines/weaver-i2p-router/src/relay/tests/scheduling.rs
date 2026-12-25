// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const OTHER: RouterHash = RouterHash::new([10; 32]);
const DEAD: RouterHash = RouterHash::new([11; 32]);

fn status(id: u32, life: u64) -> Bytes {
    Message {
        kind: MessageType::DeliveryStatus,
        id,
        expiration_ms: NOW * 1000 + life * 1000,
        payload: &[0; 12],
    }
    .encode(Header::Short, 128)
    .unwrap()
    .into()
}

#[tokio::test]
async fn dead_build_target_and_busy_link_cannot_block_ready_peers() {
    let mut l = Lab::new(None).await;
    let r = &mut l.relay;
    let now = l.env.now();
    for id in 1..=8 {
        r.queues.build(now, DEAD, status(id, 30)).unwrap();
    }
    assert!(matches!(
        r.queues.build(now, DEAD, status(9, 30)),
        Err(Error::Full)
    ));
    assert_eq!(r.next(now), Some((Priority::Build, DEAD)));
    r.enqueue(&l.env, PEER, true, status(10, 30)).unwrap();
    r.enqueue(&l.env, OTHER, false, status(11, 30)).unwrap();
    assert_eq!(
        r.next_lane(now, |_, _| true),
        Some((Priority::Control, PEER))
    );
    l.link.busy = true;
    assert!(matches!(r.send(&l.env, &mut l.link), Err(Error::Full)));
    assert_eq!(
        r.next_lane(now, |_, peer| peer == OTHER),
        Some((Priority::Own, OTHER))
    );
    let mut live = Capture {
        remote: Some(OTHER),
        ..Default::default()
    };
    assert!(r.send(&l.env, &mut live).unwrap());
    assert_eq!(live.writes, [status(11, 30)]);
    assert!(!r.send(&l.env, &mut live).unwrap());
    l.link.busy = false;
    assert!(r.send(&l.env, &mut l.link).unwrap());
    assert_eq!(l.link.writes, [status(10, 30)]);
    assert_eq!(r.next_lane(now, |_, peer| peer != DEAD), None);
    assert_eq!(r.next_deadline(), Some(now + Duration::from_secs(10)));
    l.sim.advance(Duration::from_secs(10));
    r.tick(&mut l.pool, l.env.now());
    assert!(r.next(l.env.now()).is_none());
    assert_eq!(r.next_deadline(), None);
    assert_eq!(r.counters().dropped, 8);
}

#[tokio::test]
async fn peers_rotate_fifo_and_expiry_applies_behind_a_queued_frame() {
    let mut l = Lab::new(None).await;
    let r = &mut l.relay;
    let now = l.env.now();
    for (peer, id, life) in [
        (PEER, 1, 10),
        (PEER, 2, 2),
        (PEER, 3, 10),
        (OTHER, 4, 10),
        (OTHER, 5, 10),
    ] {
        r.enqueue(&l.env, peer, false, status(id, life)).unwrap();
    }
    assert_eq!(r.next_deadline(), Some(now + Duration::from_secs(2)));
    l.sim.advance(Duration::from_secs(2));
    for (peer, id) in [(PEER, 1), (OTHER, 4), (PEER, 3), (OTHER, 5)] {
        assert_eq!(
            r.next_lane(l.env.now(), |_, _| true),
            Some((Priority::Own, peer))
        );
        l.link.remote = Some(peer);
        assert!(r.send(&l.env, &mut l.link).unwrap());
        assert_eq!(l.link.writes.pop().unwrap(), status(id, 10));
    }
    assert!(r.next_deadline().is_none());
}

#[tokio::test]
async fn unpublished_record_retries_quickly_and_uses_next_available_target() {
    let mut l = Lab::new(Some(Default::default())).await;
    let r = &mut l.relay;
    let now = l.env.now();
    assert_eq!(
        r.publish(&mut l.env, l.signed.clone(), &[]).await.unwrap(),
        0
    );
    assert_eq!(r.next_deadline(), Some(now + Duration::from_secs(1)));
    l.sim.advance(Duration::from_secs(1));
    for id in 1..=16 {
        r.enqueue(&l.env, PEER, true, status(id, 30)).unwrap();
    }
    assert!(matches!(
        r.publish(&mut l.env, l.signed.clone(), &[PEER]).await,
        Err(Error::Full)
    ));
    assert_eq!(r.next_deadline(), Some(now + Duration::from_secs(2)));
    l.sim.advance(Duration::from_secs(1));
    assert_eq!(
        r.publish(&mut l.env, l.signed, &[PEER, OTHER, OTHER])
            .await
            .unwrap(),
        1
    );
    assert_eq!(r.pending[0].unwrap().0, OTHER);
    assert!(r.pending[1].is_none());
    assert!(r.publication_due(l.env.now() + Duration::from_secs(10)));
}

#[tokio::test]
async fn previous_hop_cap_is_released_on_expiry_and_does_not_block_another_peer() {
    let policy = Options {
        max_tunnels: 32,
        ..Default::default()
    };
    let mut l = Lab::new(Some(policy)).await;
    let budget = l.relay.shared.budget.clone();
    let base = budget.used(Class::Relay);
    for id in 1..=4 {
        l.request(id, true).await;
    }
    assert_eq!(l.relay.starting[&PEER], 8);
    l.link.remote = Some(OTHER);
    l.request(5, true).await;
    l.link.remote = None;
    l.sim.advance(Duration::from_secs(1));
    l.request(6, false).await;
    assert_eq!(l.relay.previous[&PEER], 4);
    assert_eq!(l.relay.previous[&OTHER], 1);
    assert_eq!(l.relay.active(), 5);
    // The build filter's first array is charged with the first key.
    let array = l.relay.duplicate.array_bytes();
    assert!(array > 0);
    assert_eq!(
        budget.used(Class::Relay),
        base + 5 * (TRANSIT_BYTES + TRANSIT_INDEX) + array
    );
    assert!(l.relay.table.capacity() >= 5);
    l.sim.advance(LIFE);
    l.relay.tick(&mut l.pool, l.env.now());
    assert!(l.relay.previous.is_empty());
    assert_eq!(l.relay.active(), 0);
    // The index's charge and the table's room leave with the tunnels.
    assert_eq!(budget.used(Class::Relay), base + array);
    assert_eq!(l.relay.table.capacity(), 0);
}
