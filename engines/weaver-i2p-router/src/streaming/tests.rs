// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::atomic::Ordering::Relaxed;
use std::task::{Context, Poll, Waker};

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::{
    Stream,
    sim::{SimEnv, Simulation},
};
use weaver_i2p_proto::streaming::Nacks;

mod i2pd;
mod termination;

// A report's NACKs, listed as a peer's packet lists them.
fn listed(nacks: &mut Nacks) -> &mut Vec<u32> {
    match nacks {
        Nacks::Listed(list) => list,
        Nacks::Holes(_) => panic!("a peer's packet lists its NACKs"),
    }
}

fn once<T>(future: impl Future<Output = T>) -> Poll<T> {
    std::pin::pin!(future)
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

fn endpoint(seed: u8, budget: &Budget, workers: &Arc<Workers>) -> (Streams, Bytes) {
    let key = Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let mut dest = vec![seed; 391];
    dest[352..384].copy_from_slice(key.public_key().as_ref());
    dest[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    let dest: Bytes = dest.into();
    let mut streams = Streams::new(
        dest.clone(),
        Zeroizing::new([seed; 32]),
        budget.clone(),
        workers.clone(),
        Generation(1),
    )
    .unwrap();
    streams.cap = Some(4);
    (streams, dest)
}

struct Pair {
    sim: Simulation,
    env: SimEnv,
    budget: Budget,
    a: Streams,
    b: Streams,
    remote: Bytes,
}

async fn forward(env: &mut SimEnv, src: &mut Streams, dst: &mut Streams) -> bool {
    let Some(out) = src.output(env).await.unwrap() else {
        return false;
    };
    assert_eq!(out.peer, dst.local.hash());
    dst.input(env, src.local.hash(), out.data).await.unwrap();
    true
}

impl Pair {
    fn new() -> Self {
        Self::with_budget(Budget::new(64).unwrap())
    }

    fn with_budget(budget: Budget) -> Self {
        let sim = Simulation::new(UNIX_EPOCH);
        let env = sim.env(123);
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        let (a, _) = endpoint(1, &budget, &workers);
        let (b, remote) = endpoint(2, &budget, &workers);
        Self {
            sim,
            env,
            budget,
            a,
            b,
            remote,
        }
    }

    async fn connect(&mut self) -> (Stream, Stream) {
        self.b.listen(8080).unwrap();
        let (id, left) = self
            .a
            .open(&mut self.env, self.remote.clone(), 3211, 8080)
            .unwrap();
        let mut left = left.stream;
        assert!(!self.a.is_established(id).unwrap());
        assert_eq!(self.a.completed(), None);
        assert!(once(left.write(b"blocked")).is_pending());
        assert!(forward(&mut self.env, &mut self.a, &mut self.b).await);
        let (peer, right) = self.b.accept().unwrap();
        let right = right.stream;
        assert_eq!(peer, self.a.local.hash());
        assert!(forward(&mut self.env, &mut self.b, &mut self.a).await);
        assert!(self.a.is_established(id).unwrap());
        assert_eq!(self.a.completed(), Some(id));
        assert_eq!(self.a.completed(), None);
        assert_eq!(self.b.completed(), None);
        assert!(forward(&mut self.env, &mut self.a, &mut self.b).await);
        assert!(!forward(&mut self.env, &mut self.a, &mut self.b).await);
        assert!(!forward(&mut self.env, &mut self.b, &mut self.a).await);
        self.b.close_listener();
        (left, right)
    }
}

#[tokio::test]
async fn streams_to_one_destination_share_its_hold_until_the_last_closes() {
    let mut pair = Pair::new();
    let first = pair.connect().await;
    let second = pair.connect().await;
    let peer = pair.a.local.hash();
    let flows: Vec<_> = pair.b.flows.values().collect();
    assert_eq!(flows.len(), 2);
    assert!(Arc::ptr_eq(
        flows[0].rx.peer_held(),
        flows[1].rx.peer_held()
    ));
    assert!(Arc::ptr_eq(&pair.b.held[&peer], flows[0].rx.peer_held()));
    drop((first, second));
    let ids: Vec<_> = pair.b.flows.keys().copied().collect();
    for id in ids {
        pair.b.remove(id, StreamEnd::Closed);
    }
    assert!(pair.b.held.is_empty());
}

#[tokio::test]
async fn each_stream_knows_its_place_among_its_destination_streams() {
    let mut pair = Pair::new();
    let _held: Vec<_> = (0..pair.a.limit())
        .map(|_| {
            pair.a
                .open(&mut pair.env, pair.remote.clone(), 0, 0)
                .unwrap()
        })
        .collect();
    let peer = *pair.a.per_peer.keys().next().unwrap();
    let order: Vec<u32> = pair.a.per_peer[&peer].ids.clone();
    assert_eq!(order.len(), 4);
    // The last, the first, then one in the middle.
    for id in [order[3], order[0], order[2], order[1]] {
        pair.a.remove(id, StreamEnd::Closed);
        let ids = pair
            .a
            .per_peer
            .get(&peer)
            .map(|peer| peer.ids.clone())
            .unwrap_or_default();
        for (&stream, flow) in &pair.a.flows {
            let walked = ids.iter().position(|&other| other == stream);
            assert_eq!(walked, Some(flow.peer_slot));
        }
    }
    assert!(pair.a.per_peer.is_empty());
}

#[tokio::test]
async fn invalid_outbound_packet_retires_only_its_stream() {
    let mut pair = Pair::new();
    let (mut broken, _peer) = pair.connect().await;
    let id = *pair.a.flows.keys().next().unwrap();
    let (mut sender, mut recipient) = pair.connect().await;
    broken.write_all(b"bad").await.unwrap();
    pair.a.flows[&id]
        .mail
        .lock()
        .outgoing
        .front_mut()
        .unwrap()
        .bytes = Bytes::from(vec![0; MTU + 1]);
    sender.write_all(b"ok").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert_eq!(
        broken.read_u8().await.unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    let mut data = [0; 2];
    recipient.read_exact(&mut data).await.unwrap();
    assert_eq!(&data, b"ok");
}

#[tokio::test]
async fn in_order_data_gets_one_delayed_ack_and_a_gap_is_reported_at_once() {
    let mut pair = Pair::new();
    let (_left, _right) = pair.connect().await;
    let flow = pair.a.flows.values_mut().next().unwrap();
    let start = pair.env.now();
    let delay = flow.tx.ack_delay();
    let flight = 16;
    for seq in 1..=flight {
        let now = start + Duration::from_millis(u64::from(seq));
        flow.input(
            Packet {
                seq,
                ..Packet::default()
            },
            now,
            &pair.budget,
        )
        .unwrap();
        assert_eq!(flow.ack, Some(start + Duration::from_millis(1) + delay));
    }
    pair.sim.advance(delay + Duration::from_millis(1));
    let now = pair.env.now();
    pair.a.ready.push(flow.id);
    assert!(pair.a.output(&pair.env).await.unwrap().is_some());
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    let flow = pair.a.flows.values_mut().next().unwrap();
    assert_eq!(flow.unacked, 0);
    flow.input(
        Packet {
            seq: flight + 2,
            ..Packet::default()
        },
        now,
        &pair.budget,
    )
    .unwrap();
    assert_eq!(flow.ack, Some(now));
}

#[tokio::test]
async fn standalone_ack_does_not_spend_the_next_streams_grant() {
    let via = [crate::tunnels::TunnelId::fixture(1)];
    let grants = [(via[0], 8192)];
    let leases = [weaver_i2p_proto::lease::Lease {
        gateway: crate::RouterHash::new([3; 32]),
        tunnel: 9,
        expires: 600,
    }];
    for resume in [false, true] {
        let mut pair = Pair::new();
        let (mut first, _right) = pair.connect().await;
        let id = *pair.a.flows.keys().next().unwrap();
        let (mut second, _other) = pair.connect().await;
        let now = pair.env.now();
        let flow = pair.a.flows.get_mut(&id).unwrap();
        if resume {
            flow.unchokes = 1;
            flow.resume_at = Some(now);
        } else {
            flow.input(
                Packet {
                    seq: 2,
                    ..Packet::default()
                },
                now,
                &pair.budget,
            )
            .unwrap();
        }
        first.write_all(&[1; MTU]).await.unwrap();
        second.write_all(&[2; MTU]).await.unwrap();
        let (ack, token) = pair
            .a
            .output_routed(&pair.env, |_| panic!(), &via, &grants, 1, |_| &leases)
            .await
            .unwrap()
            .unwrap();
        assert!(token.is_none());
        let packet = Decoded::standalone(&ack.data, pair.a.local.hash(), pair.b.local.hash(), 1)
            .unwrap()
            .received
            .packet;
        assert_eq!(packet.seq, 0);
        if resume {
            assert_eq!(packet.delay, Some(0));
        } else {
            assert!(packet.nacks.iter().eq([1]));
        }

        // The first stream has not sent its data. The second must have
        // the entire grant available without advancing the clock.
        let (data, token) = pair
            .a
            .output_routed(&pair.env, |_| panic!(), &via, &grants, 1, |_| &leases)
            .await
            .unwrap()
            .unwrap();
        token.unwrap().sent(now);
        assert_ne!(wire::decode(&data.data).unwrap().receive_id(), id);
        assert_eq!(pair.a.flows[&id].mail.lock().outgoing.len(), 1);
    }
}

#[tokio::test]
async fn reservations_match_encoded_size_at_the_tunnel_cell_boundary() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    for (payload, choked, asks, cells) in [
        (815, false, false, 1),
        (815, true, false, 2),
        (815, false, true, 2),
        (816, false, false, 2),
    ] {
        left.write_all(&vec![0; payload]).await.unwrap();
        if !asks {
            // A packet that ends the flight asks for an ACK.
            left.write_all(&[0]).await.unwrap();
        }
        let now = pair.env.now();
        let flow = pair.a.flows.values_mut().next().unwrap();
        flow.choked = choked;
        let size = flow.queued_data_size(now).unwrap();
        let sent = pair.a.output(&pair.env).await.unwrap().unwrap();
        assert_eq!(size, sent.data.len());
        assert_eq!(pacing::cost(size), cells * 1024);
        if !asks {
            pair.a.output(&pair.env).await.unwrap().unwrap();
        }
    }
}

#[tokio::test]
async fn close_cannot_overtake_data_waiting_for_tunnel_capacity() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    left.write_all(b"last").await.unwrap();
    assert!(once(left.shutdown()).is_pending());
    let flow = pair.a.flows.values_mut().next().unwrap();
    assert!(flow.mail.lock().shutdown);
    assert!(flow.prepare(pair.env.now(), false).unwrap().is_none());
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    let mut data = [0; 4];
    right.read_exact(&mut data).await.unwrap();
    assert_eq!(&data, b"last");
}

#[tokio::test]
async fn one_fresh_segment_probes_a_missing_tail_ack_before_repair() {
    for (lost, count) in [
        (false, 1),
        (true, 1),
        (false, 2),
        (true, 2),
        (false, 3),
        (true, 3),
    ] {
        let mut pair = Pair::new();
        let (mut left, _right) = pair.connect().await;
        left.write_all(b"first").await.unwrap();
        let first = pair.a.output(&pair.env).await.unwrap().unwrap();
        if !lost {
            pair.b
                .input(&mut pair.env, pair.a.local.hash(), first.data.clone())
                .await
                .unwrap();
        }
        for _ in 1..count {
            left.write_all(b"adjacent").await.unwrap();
            assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        }
        let flow = pair.a.flows.values_mut().next().unwrap();
        let delay = Duration::from_millis(250);
        flow.tx.rto = delay;
        pair.sim.advance(delay);
        left.write_all(b"second").await.unwrap();
        let next = pair
            .a
            .output_observed(&pair.env, |_| panic!("premature resend"))
            .await
            .unwrap()
            .unwrap();
        assert_ne!(next.data, first.data);
        assert!(pair.a.output(&pair.env).await.unwrap().is_none());
        pair.b
            .input(&mut pair.env, pair.a.local.hash(), next.data)
            .await
            .unwrap();
        pair.sim.advance(ACK_DELAY);
        assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
        if lost {
            // The adjacent segments' ACKs were never delivered, so the
            // timer allows for the wait that loss looked like.
            let now = pair.env.now();
            let flow = pair.a.flows.values().next().unwrap();
            let at = flow.tx.deadline(now).unwrap();
            pair.sim.advance(at.saturating_duration_since(now));
            let repair = pair.a.output(&pair.env).await.unwrap().unwrap();
            assert_eq!(repair.data, first.data);
        } else {
            assert!(pair.a.flows.values().next().unwrap().tx.empty());
        }
    }
}

impl Pair {
    async fn routed(&mut self, local: bool, expires: u32) -> Option<(Outbound, Option<Dispatch>)> {
        let via = [crate::tunnels::TunnelId::fixture(1)];
        let leases = [weaver_i2p_proto::lease::Lease {
            gateway: crate::RouterHash::new([3; 32]),
            tunnel: 9,
            expires,
        }];
        self.a
            .output_routed(
                &self.env,
                |_| {},
                if local { &via } else { &[] },
                &[],
                1,
                |_| &leases,
            )
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn missing_paths_park_data_and_retry_one_lookup_per_destination() {
    let mut pair = Pair::new();
    let (mut first, _right) = pair.connect().await;
    let (mut second, _other) = pair.connect().await;
    let peer = pair.b.local.hash();
    first.write_all(b"one").await.unwrap();
    second.write_all(b"two").await.unwrap();
    assert!(pair.routed(false, 600).await.is_none());
    assert!(pair.a.take_lookup().is_none());
    pair.a.paths_changed();
    assert!(pair.routed(true, 1).await.is_none());
    assert_eq!(pair.a.take_lookup(), Some(peer));
    assert_eq!(pair.a.take_lookup(), None);
    let retry = pair.a.next_deadline().unwrap();
    assert_eq!(retry, pair.env.now() + Duration::from_secs(30));
    first.write_all(b"more").await.unwrap();
    assert!(pair.routed(true, 1).await.is_none());
    assert_eq!(pair.a.take_lookup(), None);
    assert_eq!(pair.a.next_deadline(), Some(retry));
    pair.sim.advance(retry - pair.env.now());
    assert!(pair.routed(true, 1).await.is_none());
    assert_eq!(pair.a.take_lookup(), Some(peer));
    assert_eq!(pair.a.take_lookup(), None);
    pair.a.leases_changed(peer);
    let (_, dispatch) = pair.routed(true, 600).await.unwrap();
    assert_eq!(dispatch.unwrap().path.lease.expires, 600);
}

#[tokio::test]
async fn graceful_shutdown_flushes_pending_data_before_fin() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    left.write_all(b"last").await.unwrap();
    let (packet, token) = pair.routed(true, 600).await.unwrap();
    let token = token.unwrap();
    assert!(once(left.shutdown()).is_pending());
    assert!(pair.routed(true, 600).await.is_none());
    assert!(!token.cancelled());
    token.sent(pair.env.now());
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), packet.data)
        .await
        .unwrap();
    pair.sim.advance(ACK_DELAY);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    let (fin, dispatch) = pair.routed(true, 600).await.unwrap();
    assert!(dispatch.is_none());
    left.shutdown().await.unwrap();
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), fin.data)
        .await
        .unwrap();
    let mut data = Vec::new();
    right.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, b"last");
}

#[tokio::test]
async fn receipt_admission_follows_arrival_even_when_a_waiter_wakes_again() {
    let mut pair = Pair::new();
    let (a, _one) = pair.connect().await;
    let first = *pair.a.flows.keys().next().unwrap();
    let (b, _two) = pair.connect().await;
    let second = *pair.a.flows.keys().find(|&&id| id != first).unwrap();
    let (mut high, mut low) = if first > second { (a, b) } else { (b, a) };
    let (high_id, low_id) = (first.max(second), first.min(second));
    let mut held: Vec<_> = std::iter::from_fn(|| pair.a.scheduler.receipts.reserve()).collect();
    high.write_u8(1).await.unwrap();
    low.write_u8(2).await.unwrap();
    assert!(pair.routed(true, 600).await.is_none());
    // Traffic on the older waiter must neither duplicate it nor move it
    // to the back. Once served it joins behind the other stream.
    high.write_u8(3).await.unwrap();
    assert!(pair.routed(true, 600).await.is_none());
    drop(held.pop().unwrap());
    let (_, first) = pair.routed(true, 600).await.unwrap();
    assert_eq!(pair.a.flows[&high_id].tx.next, 2);
    assert_eq!(pair.a.flows[&low_id].tx.next, 1);
    assert!(pair.routed(true, 600).await.is_none());
    first.unwrap().sent(pair.env.now());
    pair.a.drain_receipts();
    assert_eq!(pair.a.scheduler.next(&pair.a.ready), Some(low_id));
}

#[tokio::test]
async fn receipt_pressure_parks_before_sequence_assignment_and_fences_retired_ids() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let id = *pair.a.flows.keys().next().unwrap();
    left.write_all(&[7; MTU * 2]).await.unwrap();
    let (_, first) = pair.routed(true, 600).await.unwrap();
    let held: Vec<_> = std::iter::from_fn(|| pair.a.scheduler.receipts.reserve()).collect();
    assert!(!held.is_empty());
    let next = pair.a.flows[&id].tx.next;
    assert!(pair.routed(true, 600).await.is_none());
    assert_eq!(pair.a.flows[&id].tx.next, next);
    assert!(pair.a.next_deadline().unwrap() > pair.env.now());
    first.unwrap().sent(pair.env.now());
    let (_, second) = pair.routed(true, 600).await.unwrap();
    assert_eq!(pair.a.flows[&id].tx.next, next + 1);
    let second = second.unwrap();
    assert!(!second.cancelled());
    pair.a.remove(id, StreamEnd::Closed);
    assert!(second.cancelled());
    assert!(pair.a.scheduler.pending(id));
    drop(second);
    assert!(pair.routed(true, 600).await.is_none());
    assert!(!pair.a.scheduler.pending(id));
}

#[tokio::test]
async fn temporary_path_pause_keeps_the_original_repairs_loss_evidence() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    left.write_all(&[1; MTU]).await.unwrap();
    let (_, token) = pair.routed(true, 600).await.unwrap();
    token.unwrap().sent(pair.env.now());
    assert!(pair.routed(true, 600).await.is_none());
    pair.sim
        .advance(pair.a.next_deadline().unwrap() - pair.env.now());

    assert!(pair.routed(false, 600).await.is_none());
    pair.a.paths_changed();
    assert!(pair.routed(true, 1).await.is_none());
    pair.a.leases_changed(pair.b.local.hash());
    let (repair, token) = pair.routed(true, 700).await.unwrap();
    let flow = pair.a.flows.values().next().unwrap();
    assert!(flow.lane.parked.is_none());
    token.unwrap().sent(pair.env.now());
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), repair.data)
        .await
        .unwrap();
    pair.sim.advance(ACK_DELAY);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    let flow = pair.a.flows.values().next().unwrap();
    assert_eq!(flow.tx.delivered, 2 * 1024);
    assert_eq!(flow.tx.migrated_acks, 0);
}

#[tokio::test]
async fn replacement_drains_a_lost_flight_without_fresh_data_or_false_stalls() {
    use crate::tunnels::TunnelId;
    use weaver_i2p_proto::lease::Lease;

    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    left.write_all(&[1; MTU * 5]).await.unwrap();
    for _ in 0..5 {
        let (_, token) = pair.routed(true, 600).await.unwrap();
        token.unwrap().sent(pair.env.now());
    }
    assert!(pair.routed(true, 600).await.is_none());
    pair.sim
        .advance(pair.a.next_deadline().unwrap() - pair.env.now());

    let via = [2, 3].map(TunnelId::fixture);
    let grants = [(via[0], 4000)];
    let leases = [Lease {
        gateway: crate::RouterHash::new([3; 32]),
        tunnel: 10,
        expires: 600,
    }];
    // Withhold every original. Deliver and ACK only the replacement's
    // repairs, spanning the two-second stalled-path threshold.
    for n in 1..=5 {
        let local = if n == 1 { &via[..1] } else { &via[..] };
        let (packet, token) = pair
            .a
            .output_routed(&pair.env, |_| {}, local, &grants, 1, |_| &leases)
            .await
            .unwrap()
            .unwrap();
        let token = token.unwrap();
        assert!(token.path.via == via[0]);
        token.sent(pair.env.now());
        pair.b
            .input(&mut pair.env, pair.a.local.hash(), packet.data)
            .await
            .unwrap();
        pair.sim.advance(ACK_DELAY);
        assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
        let flow = pair.a.flows.values().next().unwrap();
        assert!(flow.lane.repairing_since.is_none());
        assert_eq!(flow.tx.migrated_acks, n);
        assert_eq!(flow.tx.delivered, 0);
        pair.sim.advance(Duration::from_millis(550));
    }
    assert!(pair.a.flows.values().next().unwrap().tx.empty());
}

#[tokio::test]
async fn dispatch_starts_the_timer_and_late_ack_cancels_queued_repair() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    measure_resends();
    left.write_all(b"once").await.unwrap();
    let (first, dispatch) = pair.routed(true, 600).await.unwrap();
    pair.sim.advance(Duration::from_secs(10));
    assert!(pair.routed(true, 600).await.is_none());
    assert!(
        pair.a
            .flows
            .values()
            .next()
            .unwrap()
            .tx
            .deadline(pair.env.now())
            .is_none()
    );
    drop(dispatch.unwrap());
    let (retry, dispatch) = pair.routed(true, 600).await.unwrap();
    assert_eq!(retry.data, first.data);
    dispatch.unwrap().sent(pair.env.now());
    assert!(pair.routed(true, 600).await.is_none());
    let due = pair.a.next_deadline().unwrap();
    assert_eq!(
        due,
        pair.env.now() + pair.a.flows.values().next().unwrap().tx.rto
    );
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), retry.data)
        .await
        .unwrap();
    pair.sim.advance(due - pair.env.now());
    assert!(pair.routed(true, 1).await.is_none());
    assert!(pair.a.next_deadline().unwrap() > pair.env.now());
    pair.a.leases_changed(pair.b.local.hash());
    let (repair, dispatch) = pair.routed(true, 600).await.unwrap();
    let dispatch = dispatch.unwrap();
    assert_eq!(repair.data, first.data);
    assert!(!dispatch.cancelled());
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(dispatch.cancelled());
    drop(dispatch);
    assert!(pair.routed(true, 600).await.is_none());
    assert!(pair.a.flows.values().next().unwrap().tx.empty());
    let counts = observed_resends();
    assert_eq!(counts.attempted_bytes, first.data.len() as u64);
    assert_eq!(counts.committed_bytes, 0);
    assert_eq!(counts.fresh_probes, 0);
}

#[tokio::test]
async fn measured_resends_separate_fresh_probes_and_cut_at_batch_commit() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    left.write_all(b"first").await.unwrap();
    let (first, token) = pair.routed(true, 600).await.unwrap();
    token.unwrap().sent(pair.env.now());
    pair.a.drain_receipts();
    let delay = Duration::from_millis(250);
    let flow = pair.a.flows.values_mut().next().unwrap();
    flow.tx.rto = delay;

    measure_resends();
    pair.sim.advance(delay);
    left.write_all(b"probe").await.unwrap();
    let (probe, token) = pair.routed(true, 600).await.unwrap();
    assert_ne!(first.data, probe.data);
    token.unwrap().sent(pair.env.now());
    pair.sim.advance(delay);
    let (repair, token) = pair.routed(true, 600).await.unwrap();
    assert_eq!(repair.data, first.data);
    let bytes = repair.data.len() as u64;
    let scheduled = observed_resends();
    assert_eq!(scheduled.attempted_bytes, bytes);
    assert_eq!(scheduled.committed_bytes, 0);
    assert_eq!(scheduled.fresh_probes, 1);

    measure_resends();
    token.unwrap().sent(pair.env.now());
    let committed = observed_resends();
    assert_eq!(committed.attempted_bytes, 0);
    assert_eq!(committed.committed_bytes, bytes);
    assert_eq!(committed.fresh_probes, 0);
}

#[tokio::test]
async fn measured_choices_count_live_gateway_tunnel_pairs_on_fresh_sends() {
    use weaver_i2p_proto::lease::Lease;

    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let via = [crate::tunnels::TunnelId::fixture(1)];
    let base = Lease {
        gateway: crate::RouterHash::new([3; 32]),
        tunnel: 9,
        expires: 600,
    };
    let leases = [
        base,
        Lease {
            expires: 700,
            ..base
        },
        Lease { tunnel: 10, ..base },
        Lease {
            gateway: crate::RouterHash::new([4; 32]),
            ..base
        },
        Lease {
            tunnel: 11,
            expires: 1,
            ..base
        },
    ];
    left.write_all(&[7; MTU * 2]).await.unwrap();
    measure_paths();
    for choices in [&leases[..1], &leases[..]] {
        let (_, token) = pair
            .a
            .output_routed(&pair.env, |_| panic!(), &via, &[], 1, |_| choices)
            .await
            .unwrap()
            .unwrap();
        token.unwrap().sent(pair.env.now());
    }
    // A sticky flow still uses only the original path.
    assert_eq!(observed_paths(), (1, 1, 1, 3));
}

#[tokio::test]
async fn retired_paths_wake_pacing_sleepers_before_the_old_booking() {
    use crate::tunnels::TunnelId;
    use weaver_i2p_proto::lease::Lease;

    for retire_local in [true, false] {
        let mut pair = Pair::new();
        let (mut left, _right) = pair.connect().await;
        let mut via = [TunnelId::fixture(1)];
        let mut leases = [Lease {
            gateway: crate::RouterHash::new([3; 32]),
            tunnel: 9,
            expires: 600,
        }];
        let limit = [(via[0], 8192)];
        let grants = if retire_local { &limit[..] } else { &[] };
        pair.a.attached(&via);
        measure_paths();
        left.write_all(&[1; MTU]).await.unwrap();
        let (_, token) = pair
            .a
            .output_routed(&pair.env, |_| panic!(), &via, grants, 1, |_| &leases)
            .await
            .unwrap()
            .unwrap();
        token.unwrap().sent(pair.env.now());
        assert!(
            pair.a
                .output_routed(&pair.env, |_| panic!(), &via, grants, 1, |_| &leases)
                .await
                .unwrap()
                .is_none()
        );
        if !retire_local {
            // Model a reservation held only by the old remote lease.
            let flow = pair.a.flows.values_mut().next().unwrap();
            flow.lane.reserved = Some(pair.env.now() + Duration::from_secs(1));
        }
        left.write_all(&[2; MTU]).await.unwrap();
        assert!(
            pair.a
                .output_routed(&pair.env, |_| panic!(), &via, grants, 1, |_| &leases)
                .await
                .unwrap()
                .is_none()
        );
        let booking = pair.a.flows.values().next().unwrap().lane.reserved.unwrap();
        assert!(booking > pair.env.now());
        assert_eq!(pair.a.next_deadline(), Some(booking));

        if retire_local {
            via[0] = TunnelId::fixture(2);
            pair.a.attached(&via);
        } else {
            leases[0].tunnel += 1;
            pair.a.leases_changed(pair.b.local.hash());
        }
        let (_, token) = pair
            .a
            .output_routed(&pair.env, |_| panic!(), &via, &[], 1, |_| &leases)
            .await
            .unwrap()
            .unwrap();
        let token = token.unwrap();
        assert!(token.path.via == via[0]);
        assert_eq!(token.path.lease, leases[0]);
        token.sent(pair.env.now());
        let (local, remote, min, max) = observed_paths();
        assert_eq!((local, remote), if retire_local { (2, 1) } else { (1, 2) });
        assert_eq!((min, max), (1, 1));
    }
}

#[tokio::test]
async fn a_lost_flight_waits_for_its_path_without_holding_reverse_acks() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    let via = [crate::tunnels::TunnelId::fixture(1)];
    let leases = [weaver_i2p_proto::lease::Lease {
        gateway: crate::RouterHash::new([3; 32]),
        tunnel: 9,
        expires: 600,
    }];
    left.write_all(&[1; MTU * 3]).await.unwrap();
    for _ in 0..3 {
        let (_, dispatch) = pair
            .a
            .output_routed(&pair.env, |_| panic!(), &via, &[], 1, |_| &leases)
            .await
            .unwrap()
            .unwrap();
        let dispatch = dispatch.unwrap();
        assert!(dispatch.path.via == via[0]);
        dispatch.sent(pair.env.now());
    }
    pair.sim.advance(Duration::from_secs(10));
    let mut repairs = 0;
    for expected in [true, false] {
        let item = pair
            .a
            .output_routed(&pair.env, |_| repairs += 1, &via, &[], 1, |_| &leases)
            .await
            .unwrap();
        assert_eq!(item.is_some(), expected);
        if let Some((_, dispatch)) = item {
            dispatch.unwrap().sent(pair.env.now());
        }
    }
    assert_eq!(repairs, 1);
    let retry = pair.a.next_deadline().unwrap();
    assert!(retry > pair.env.now());
    right.write_all(b"reverse").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    pair.sim.advance(ACK_DELAY);
    assert!(pair.env.now() < retry);
    let (ack, _) = pair
        .a
        .output_routed(&pair.env, |_| panic!(), &via, &[], 1, |_| &leases)
        .await
        .unwrap()
        .unwrap();
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), ack.data)
        .await
        .unwrap();
    assert!(pair.b.flows.values().next().unwrap().tx.empty());
    pair.sim.advance(retry - pair.env.now());
    assert!(
        pair.a
            .output_routed(&pair.env, |_| repairs += 1, &via, &[], 1, |_| &leases)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(repairs, 2);
}

#[test]
fn stale_gap_reports_cannot_exhaust_a_repaired_packet() {
    let pair = Pair::new();
    let now = pair.env.now();
    let message = |n| Outbound {
        peer: pair.b.local.hash(),
        data: Bytes::from(vec![n]),
        turn: 0,
        _charge: Arc::new(pair.budget.charge(Class::Streams, 1).unwrap()),
    };
    let mut tx = SendWindow::new();
    for n in 0..3 {
        tx.remember(message(n), now, false);
    }
    let mut report = Packet {
        ack: Some(2),
        nacks: Nacks::Listed(vec![0]),
        ..Packet::default()
    };
    for _ in 0..2 {
        tx.acknowledge(&report, now).unwrap();
    }
    assert_eq!(tx.retransmit(now).unwrap().unwrap().data[0], 0);
    tx.remember(message(3), now, false);
    for _ in 0..24 {
        tx.acknowledge(&report, now).unwrap();
        assert!(tx.retransmit(now).unwrap().is_none());
    }
    // Extending the boundary to include a missing tail proves no progress,
    // and nothing sent after the tail has arrived, so neither is lost.
    report.ack = Some(3);
    listed(&mut report.nacks).push(3);
    for _ in 0..2 {
        tx.acknowledge(&report, now).unwrap();
    }
    assert!(tx.retransmit(now).unwrap().is_none());
    listed(&mut report.nacks).pop();
    for _ in 0..2 {
        tx.acknowledge(&report, now).unwrap();
    }
    assert_eq!(tx.retransmit(now).unwrap().unwrap().data[0], 0);
    // If that repair is lost too, the timer must still make progress.
    let deadline = tx.deadline(now).unwrap();
    assert!(deadline > now);
    assert_eq!(tx.retransmit(deadline).unwrap().unwrap().data[0], 0);
    listed(&mut report.nacks).clear();
    tx.acknowledge(&report, deadline).unwrap();
    assert!(tx.empty());
}

#[test]
fn delayed_ack_uses_the_measured_rtt_with_a_floor_and_ceiling() {
    let pair = Pair::new();
    let start = pair.env.now();
    for (sample, expected) in [(1, 5), (80, 20), (400, 100), (2000, 200)] {
        let mut tx = SendWindow::new();
        assert_eq!(tx.ack_delay(), ACK_DELAY);
        tx.remember(
            Outbound {
                peer: pair.b.local.hash(),
                data: Bytes::new(),
                turn: 0,
                _charge: Arc::new(pair.budget.charge(Class::Streams, 1).unwrap()),
            },
            start,
            false,
        );
        tx.acknowledge(
            &Packet {
                ack: Some(0),
                ..Packet::default()
            },
            start + Duration::from_millis(sample),
        )
        .unwrap();
        assert_eq!(tx.ack_delay(), Duration::from_millis(expected));
    }
}

#[test]
fn a_repaired_flight_is_credited_once_and_backs_off_until_a_fresh_sample() {
    let pair = Pair::new();
    let mut tx = SendWindow::new();
    let message = |len| Outbound {
        peer: pair.b.local.hash(),
        data: Bytes::from(vec![0; len]),
        turn: 0,
        _charge: Arc::new(pair.budget.charge(Class::Streams, len).unwrap()),
    };
    let ack = |seq| Packet {
        ack: Some(seq),
        ..Packet::default()
    };
    let start = pair.env.now();
    let now = start + Duration::from_millis(100);
    tx.remember(message(1), start, false);
    tx.acknowledge(&ack(0), now).unwrap();
    let measured = tx.rto;
    tx.remember(message(1861), now, false);
    tx.remember(message(201), now, false);
    // The first expiry is a tail probe; the timer then runs from it.
    let probe = now + measured;
    assert!(tx.retransmit(probe).unwrap().is_some());
    let retry = probe + measured;
    for _ in 0..2 {
        assert!(tx.retransmit(retry).unwrap().is_some());
    }
    let received = retry + ACK_DELAY;
    tx.acknowledge(&ack(1), received).unwrap();
    assert_eq!(tx.rto, measured * 2);
    assert_eq!(tx.delivered, 2 * 1024);
    tx.acknowledge(&ack(2), received).unwrap();
    tx.acknowledge(&ack(2), received).unwrap();
    assert_eq!(tx.delivered, 3 * 1024);
    // The resends answered nothing about the round trip. The next flight
    // keeps the backoff until one of its own packets is measured.
    tx.remember(message(1861), received, false);
    assert_eq!(tx.timeout_due().unwrap().1, received + measured * 2);
    tx.acknowledge(&ack(3), received + Duration::from_millis(100))
        .unwrap();
    assert!(tx.rto < measured * 2);
}

fn numbered(pair: &Pair, n: u32) -> Outbound {
    Outbound {
        peer: pair.b.local.hash(),
        data: Bytes::from(n.to_be_bytes().to_vec()),
        turn: 0,
        _charge: Arc::new(pair.budget.charge(Class::Streams, 4).unwrap()),
    }
}

fn ack_through(seq: u32, nacks: Vec<u32>) -> Packet {
    Packet {
        ack: Some(seq),
        nacks: Nacks::Listed(nacks),
        ..Packet::default()
    }
}

// Sends what the window allows at `now`, returning how many packets went.
fn fill(pair: &Pair, tx: &mut SendWindow, now: Instant) -> u32 {
    let first = tx.next;
    while tx.room(now) {
        tx.remember(numbered(pair, tx.next), now, false);
    }
    tx.next - first
}

// The opening packet is answered after one 100 ms round trip.
fn opened(pair: &Pair) -> (SendWindow, Instant) {
    let mut tx = SendWindow::new();
    let start = pair.env.now();
    tx.remember(numbered(pair, 0), start, false);
    let now = start + Duration::from_millis(100);
    tx.acknowledge(&ack_through(0, vec![]), now).unwrap();
    (tx, now)
}

#[test]
fn a_peer_holding_every_ack_half_a_second_never_trips_the_timer() {
    // The peer ignores ACK requests and answers 500 ms after the first
    // packet it has not acknowledged, as Java does unasked.
    let pair = Pair::new();
    let way = Duration::from_millis(50);
    let hold = Duration::from_millis(500);
    let (mut tx, mut now) = opened(&pair);
    tx.span = window::WIDE_SPAN;
    let mut flight = 0;
    for round in 0..6 {
        // The path controller doubles the cap each flight.
        tx.set_cap(pacing::INITIAL_WINDOW << round, None);
        let sent = fill(&pair, &mut tx, now);
        assert!(sent > flight, "the window grew from {flight} to {sent}");
        flight = sent;
        let answer = now + way + hold + way;
        assert!(tx.deadline(now).unwrap() > answer);
        now = answer;
        tx.acknowledge(&ack_through(tx.next - 1, vec![]), now)
            .unwrap();
        assert!(tx.empty());
    }
}

#[tokio::test]
async fn a_peer_that_honours_the_request_acks_the_end_of_a_flight_at_once() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    left.write_all(b"end").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    // No time passes: the ACK leaves as the packet arrives.
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(pair.a.flows.values().next().unwrap().tx.empty());
    let mut data = [0; 3];
    right.read_exact(&mut data).await.unwrap();
    assert_eq!(&data, b"end");
}

#[test]
fn a_timeout_answered_by_data_sent_before_it_restores_the_window() {
    let pair = Pair::new();
    let (mut tx, mut now) = opened(&pair);
    fill(&pair, &mut tx, now);
    now += Duration::from_millis(100);
    tx.acknowledge(&ack_through(tx.next - 1, vec![]), now)
        .unwrap();
    let sent = now;
    let head = tx.next;
    let window = fill(&pair, &mut tx, sent);
    let probe = tx.deadline(sent).unwrap();
    assert!(tx.retransmit(probe).unwrap().is_some());
    let at = tx.deadline(probe).unwrap();
    assert_eq!(
        tx.retransmit(at).unwrap().unwrap().data,
        numbered(&pair, head).data
    );
    assert!(!tx.room(at));
    // The peer held one ACK for the whole flight; it lands after the resend.
    let answer = at + Duration::from_millis(100);
    tx.acknowledge(&ack_through(tx.next - 1, vec![]), answer)
        .unwrap();
    assert!(tx.empty());
    assert!(fill(&pair, &mut tx, answer) >= window);
    assert!(tx.rto > answer - sent - Duration::from_millis(100));
}

#[test]
fn a_real_loss_keeps_the_backoff_and_leaves_the_cap_to_the_path_controller() {
    for reported in [false, true] {
        let pair = Pair::new();
        let (mut tx, mut now) = opened(&pair);
        fill(&pair, &mut tx, now);
        now += Duration::from_millis(100);
        tx.acknowledge(&ack_through(tx.next - 1, vec![]), now)
            .unwrap();
        let head = tx.next;
        let window = fill(&pair, &mut tx, now);
        let last = tx.next - 1;
        let probe = tx.deadline(now).unwrap();
        assert!(tx.retransmit(probe).unwrap().is_some());
        let at = tx.deadline(probe).unwrap();
        let prior = tx.rto;
        assert_eq!(
            tx.retransmit(at).unwrap().unwrap().data,
            numbered(&pair, head).data
        );
        let backed = tx.rto;
        assert_eq!(backed, prior * 2);
        let answer = at + Duration::from_millis(100);
        if reported {
            // A report sent before the resend arrived names the head
            // missing, so a later ACK covering it is the resend's.
            tx.acknowledge(
                &ack_through(head + 4, vec![head]),
                at + Duration::from_millis(10),
            )
            .unwrap();
            tx.acknowledge(&ack_through(last, vec![]), answer).unwrap();
            assert!(tx.empty());
        } else {
            // The whole flight was lost: the answer covers the resend only.
            tx.acknowledge(&ack_through(head, vec![]), answer).unwrap();
            while tx.retransmit(answer).unwrap().is_some() {}
            tx.acknowledge(
                &ack_through(last, vec![]),
                answer + Duration::from_millis(100),
            )
            .unwrap();
            assert!(tx.empty());
        }
        // The window keeps no congestion state of its own.
        assert_eq!(
            fill(&pair, &mut tx, answer + Duration::from_millis(100)),
            window
        );
        assert_eq!(tx.rto, backed);
    }
}

#[test]
fn burst_loss_recovers_all_holes_from_one_report() {
    let pair = Pair::new();
    let now = pair.env.now();
    let mut tx = SendWindow::new();
    for n in 0..5 {
        tx.remember(
            Outbound {
                peer: pair.b.local.hash(),
                data: Bytes::from(vec![n]),
                turn: 0,
                _charge: Arc::new(pair.budget.charge(Class::Streams, 1).unwrap()),
            },
            now,
            false,
        );
    }
    let ack = Packet {
        ack: Some(4),
        nacks: Nacks::Listed(vec![0, 2, 3]),
        ..Packet::default()
    };
    // One report shows every hole; repeating it changes nothing.
    for _ in 0..2 {
        tx.acknowledge(&ack, now).unwrap();
    }
    let initial = tx.rto;
    for n in [0, 2, 3] {
        let item = tx.retransmit(now).unwrap().unwrap();
        assert_eq!(item.data[0], n);
    }
    assert!(tx.retransmit(now).unwrap().is_none());
    // Fast repairs leave the timer alone.
    assert_eq!(tx.rto, initial);
}

#[test]
fn selective_acks_unlink_retries_across_window_wrap() {
    let pair = Pair::new();
    let mut tx = SendWindow::new();
    let now = pair.env.now();
    let wrap = window::WINDOW as u32;
    for n in 0..wrap + 4 {
        assert!(tx.room(now));
        tx.remember(
            Outbound {
                peer: pair.b.local.hash(),
                data: Bytes::from(n.to_be_bytes().to_vec()),
                turn: 0,
                _charge: Arc::new(pair.budget.charge(Class::Streams, 1).unwrap()),
            },
            now,
            false,
        );
        if n < wrap - 3 {
            tx.acknowledge(
                &Packet {
                    ack: Some(n),
                    ..Packet::default()
                },
                now,
            )
            .unwrap();
        }
    }
    let mut ack = Packet {
        ack: Some(wrap + 3),
        nacks: Nacks::Listed(vec![wrap - 3, wrap - 2, wrap - 1, wrap, wrap + 2, wrap + 3]),
        ..Packet::default()
    };
    tx.acknowledge(&ack, now).unwrap();
    tx.acknowledge(&ack, now).unwrap();
    // ACK the head, middle and tail before the driver drains the fast queue.
    ack.nacks = Nacks::Listed(vec![wrap - 2, wrap, wrap + 2]);
    tx.acknowledge(&ack, now).unwrap();
    for seq in ack.nacks.iter() {
        let retry = tx.retransmit(now).unwrap().unwrap();
        assert_eq!(retry.data.as_ref(), &seq.to_be_bytes());
    }
    assert!(tx.retransmit(now).unwrap().is_none());
    listed(&mut ack.nacks).clear();
    tx.acknowledge(&ack, now).unwrap();
    assert!(tx.empty());
    assert!(tx.deadline(now).is_none());
}

#[tokio::test]
async fn standalone_rtt_probe_gets_one_plain_ack_without_a_reply_loop() {
    let mut pair = Pair::new();
    let (_left, _right) = pair.connect().await;
    let id = *pair.a.flows.keys().next().unwrap();
    for expected in [true, false, true] {
        let flow = pair.a.flows.get_mut(&id).unwrap();
        flow.input(
            Packet {
                delay: Some(0),
                ack: Some(0),
                ..Packet::default()
            },
            pair.env.now(),
            &pair.budget,
        )
        .unwrap();
        pair.a.ready.push(id);
        let reply = pair.a.output(&pair.env).await.unwrap();
        assert_eq!(reply.is_some(), expected);
        if let Some(reply) = reply {
            let peer = pair.a.local.hash();
            let packet = Decoded::standalone(&reply.data, peer, pair.b.local.hash(), 1)
                .unwrap()
                .received
                .packet;
            assert_eq!((packet.seq, packet.ack, packet.delay), (0, Some(0), None));
            pair.b.input(&mut pair.env, peer, reply.data).await.unwrap();
            assert!(pair.b.output(&pair.env).await.unwrap().is_none());
        } else {
            pair.sim.advance(ACK_DELAY);
        }
    }
}

// Full packets, each ACKed on arrival, until the unread data reaches the
// receiver's bound and it chokes the sender. Returns the packets sent.
async fn fill_until_choked(pair: &mut Pair, left: &mut Stream) -> usize {
    let mut sent = 0;
    while !pair.b.flows.values().next().unwrap().rx.blocked {
        left.write_all(&[sent as u8; MTU]).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        let _ = forward(&mut pair.env, &mut pair.b, &mut pair.a).await;
        sent += 1;
    }
    let _ = forward(&mut pair.env, &mut pair.b, &mut pair.a).await;
    sent
}

// Not 61000: i2pd caps a sender at 64 packets for the whole routing
// session on that value (i2pd Streaming.cpp:507-513, 1063-1064).
#[tokio::test]
async fn a_full_reader_choke_carries_60001() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let mut delays = Vec::new();
    while !pair.b.flows.values().next().unwrap().rx.blocked {
        left.write_all(&[0; MTU]).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        while let Some(out) = pair.b.output(&pair.env).await.unwrap() {
            let packet =
                Decoded::standalone(&out.data, pair.b.local.hash(), pair.a.local.hash(), 1)
                    .unwrap()
                    .received
                    .packet;
            delays.extend(packet.delay);
            let peer = pair.b.local.hash();
            pair.a.input(&mut pair.env, peer, out.data).await.unwrap();
        }
    }
    assert_eq!(delays, [60_001]);
}

// Packets `seqs` arrive at the one stream of `pair.a`, all at once; returns
// the packets the peer receives in answer.
async fn answers(pair: &mut Pair, seqs: impl IntoIterator<Item = u32>) -> Vec<Packet> {
    answers_to(pair, seqs.into_iter().map(|seq| (seq, 0))).await
}

// As `answers`, for packets of the payload sizes given.
async fn answers_to(
    pair: &mut Pair,
    packets: impl IntoIterator<Item = (u32, usize)>,
) -> Vec<Packet> {
    let now = pair.env.now();
    let flow = pair.a.flows.values_mut().next().unwrap();
    for (seq, size) in packets {
        let packet = Packet {
            seq,
            payload: vec![0; size].into(),
            ..Packet::default()
        };
        flow.input(packet, now, &pair.budget).unwrap();
    }
    let due = flow.ack.unwrap();
    pair.sim.advance(due.saturating_duration_since(now));
    pair.a.ready.push(pair.a.flows.values().next().unwrap().id);
    let (a, b) = (pair.a.local.hash(), pair.b.local.hash());
    let mut sent = Vec::new();
    while let Some(out) = pair.a.output(&pair.env).await.unwrap() {
        let decoded = Decoded::standalone(&out.data, a, b, 1).unwrap();
        sent.push(decoded.received.packet);
    }
    assert!(!sent.is_empty());
    sent
}

fn missing(packet: &Packet) -> Vec<u32> {
    packet.nacks.iter().collect()
}

const TAKEN: u32 = window::RECEIVE_SPAN as u32;

// A pool whose share for one destination is above a stream's own ceiling,
// so that alone bounds it.
fn roomy() -> Pair {
    Pair::with_budget(Budget::new(256).unwrap())
}

// An i2pd sender met on the network ran 600 to 1,400 packets past a hole
// that had not closed: selective ACKs give it back its window, which counts
// packets (Streaming.cpp:777-835). Every arrival is kept and reported, so
// it repairs what was lost and nothing else.
#[tokio::test]
async fn a_sender_three_windows_past_its_hole_has_every_arrival_kept() {
    // The hole alone, then one packet lost in every ten.
    for every in [u32::MAX, 10] {
        let mut pair = roomy();
        let (mut left, _right) = pair.connect().await;
        let hole = pair.a.flows.values().next().unwrap().rx.next();
        let lost = |seq: &u32| (seq - hole).is_multiple_of(every);
        let mut end = hole;
        for top in (601..=1_401).step_by(100).map(|run| hole + run + 1) {
            let run = (end..top).filter(|seq| !lost(seq)).map(|seq| (seq, MTU));
            for packet in answers_to(&mut pair, run).await {
                assert_eq!((packet.ack, packet.delay), (Some(top - 1), None));
                let named = (hole..top).filter(lost);
                assert!(missing(&packet).into_iter().eq(named));
            }
            end = top;
        }
        let gaps: Vec<u32> = (hole..end).filter(lost).collect();
        let kept = (end - hole) as usize - gaps.len();
        assert_eq!(holds(&pair), (0, kept * FULL));
        assert!(kept * FULL <= window::RECEIVE_BOUND);
        // The repairs alone complete the run, and no choke is ever stated.
        for packet in answers_to(&mut pair, gaps.into_iter().map(|seq| (seq, MTU))).await {
            assert_eq!((packet.ack, packet.delay), (Some(end - 1), None));
            assert!(packet.nacks.is_empty());
        }
        let mut bytes = vec![0; (end - hole) as usize * MTU];
        left.read_exact(&mut bytes).await.unwrap();
        assert_eq!(holds(&pair).0, 0);
    }
}

// i2pd's sender can run further past a packet it has not seen
// acknowledged than the span taken. Told nothing, it resends one packet per timeout and sends a
// new one after each, so the missing run never shrinks (Streaming.cpp:
// 1818-1849). Told of the drop, it sends nothing new and repairs from its
// oldest packet at its paced rate (Streaming.cpp:500-504, 1871-1888).
#[tokio::test]
async fn a_sender_that_ran_past_the_span_is_choked_until_the_gap_closes() {
    let mut pair = Pair::new();
    let (_left, _right) = pair.connect().await;
    let hole = pair.a.flows.values().next().unwrap().rx.next();
    let lost = hole + 436;
    // The sender runs past the span. What lies there is
    // dropped, and every ACK says so and still names the hole.
    for packet in answers(&mut pair, hole + 1..lost).await {
        assert_eq!((packet.ack, packet.delay), (Some(lost - 1), None));
        assert_eq!(missing(&packet), [hole]);
    }
    for seq in [hole + TAKEN, hole + 1_784, hole + 1_873, hole + 2] {
        for packet in answers(&mut pair, [seq]).await {
            assert_eq!((packet.ack, packet.delay), (Some(lost - 1), Some(65_535)));
            assert_eq!(missing(&packet), [hole]);
        }
    }
    // The hole closes, and the dropped packets are within the span.
    for packet in answers(&mut pair, [hole]).await {
        assert_eq!((packet.ack, packet.delay), (Some(lost - 1), Some(0)));
        assert!(packet.nacks.is_empty());
    }
    // The next packet shows 1,438 missing, more than one ACK lists. Each
    // ACK lists the lowest 255 and states no choke.
    let top = hole + 1_874;
    for packet in answers(&mut pair, [top]).await {
        assert_eq!((packet.ack, packet.delay), (Some(lost + 254), Some(0)));
        assert!(missing(&packet).into_iter().eq(lost..lost + 255));
    }
    for seq in lost..top {
        let left = top - seq - 1;
        for packet in answers(&mut pair, [seq]).await {
            if left == 0 {
                assert_eq!(packet.ack, Some(top));
                assert!(packet.nacks.is_empty());
            } else if left > 255 {
                assert_eq!(packet.ack, Some(seq + 255));
                assert!(packet.delay.is_none_or(|delay| delay == 0));
                assert!(missing(&packet).into_iter().eq(seq + 1..seq + 256));
            } else {
                assert_eq!(packet.ack, Some(top));
                assert!(packet.delay.is_none_or(|delay| delay == 0));
                assert!(missing(&packet).into_iter().eq(seq + 1..top));
            }
        }
    }
}

// A dropped packet chokes the sender when nothing is held past the hole,
// too, and the choke is lifted as a full reader's is.
#[tokio::test]
async fn a_dropped_packet_chokes_with_nothing_held_and_is_lifted_on_seven_packets() {
    let mut pair = Pair::new();
    let (_left, _right) = pair.connect().await;
    let next = pair.a.flows.values().next().unwrap().rx.next();
    for packet in answers(&mut pair, [next + TAKEN]).await {
        assert_eq!((packet.ack, packet.delay), (Some(next - 1), Some(65_535)));
        assert!(packet.nacks.is_empty());
    }
    let mut delays = Vec::new();
    for seq in next..next + 9 {
        delays.extend(answers(&mut pair, [seq]).await.iter().map(|p| p.delay));
    }
    assert_eq!(delays[..7], [Some(0); 7]);
    assert!(delays[7..].iter().all(Option::is_none));
}

// A choked sender repairs from its oldest unacknowledged packet, so it is
// told what a full reader holds past a hole. Data sent meanwhile carries no
// ACK: a lower one without the list would take the report back.
#[tokio::test]
async fn a_full_reader_chokes_and_still_names_its_hole() {
    let mut pair = roomy();
    let (mut left, _right) = pair.connect().await;
    let now = pair.env.now();
    let flow = pair.a.flows.values_mut().next().unwrap();
    let first = flow.rx.next();
    let hole = first + TAKEN * 3 / 2;
    let held = hole + 1..hole + 11;
    let split = hole - 468;
    for seq in (first..split).chain(held.clone()).chain(split..hole) {
        let packet = Packet {
            seq,
            payload: vec![0; MTU].into(),
            ..Packet::default()
        };
        flow.input(packet, now, &pair.budget).unwrap();
    }
    assert!(flow.rx.blocked);
    left.write_all(b"reverse").await.unwrap();
    pair.a.ready.push(pair.a.flows.values().next().unwrap().id);
    let (a, b) = (pair.a.local.hash(), pair.b.local.hash());
    let mut sent = Vec::new();
    while let Some(out) = pair.a.output(&pair.env).await.unwrap() {
        let decoded = Decoded::standalone(&out.data, a, b, 1).unwrap();
        sent.push(decoded.received.packet);
    }
    let [ack, data] = &sent[..] else {
        panic!("{} packets sent", sent.len());
    };
    assert_eq!((ack.seq, ack.ack), (0, Some(held.end - 1)));
    assert_eq!(missing(ack), [hole]);
    assert_eq!(ack.delay, Some(60_001));
    assert_eq!(&data.payload[..], b"reverse");
    assert_eq!((data.ack, data.delay), (None, Some(60_001)));
    assert!(data.nacks.is_empty());
}

const FULL: usize = MTU + window::RECEIVE_OVERHEAD;

// The one stream of `pair.a`: charged bytes unread, and those with what is
// held ahead of a hole.
fn holds(pair: &Pair) -> (usize, usize) {
    let rx = &pair.a.flows.values().next().unwrap().rx;
    let app = pair.a.flows.values().next().unwrap().mail.lock();
    let unread = app.queued() + app.incoming.len() * window::RECEIVE_OVERHEAD;
    (unread, rx.peer_held().load(Relaxed))
}

// A closed hole hands the reader a window it has had no turn to read. The
// sizes and order are those of a stream met on the network: 507 packets
// released at once, and five more, 402 to 406 past the next hole, before
// the reader ran.
#[tokio::test]
async fn a_window_released_at_once_is_no_slow_reader_and_loses_no_arrival() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let first = pair.a.flows.values().next().unwrap().rx.next();
    let hole = first + 6;
    let next = hole + 507;
    let unread = (first..hole).map(|seq| (seq, if seq == first { 136 } else { MTU }));
    let ahead = (hole + 1..next).map(|seq| (seq, MTU));
    for packet in answers_to(&mut pair, unread.chain(ahead)).await {
        assert_eq!((packet.ack, packet.delay), (Some(next - 1), None));
        assert_eq!(missing(&packet), [hole]);
    }
    assert_eq!(holds(&pair), (10_060, 10_060 + 989_736));
    for packet in answers_to(&mut pair, [(hole, MTU)]).await {
        assert_eq!((packet.ack, packet.delay), (Some(next - 1), None));
        assert!(packet.nacks.is_empty());
    }
    assert_eq!(holds(&pair), (1_001_752, 1_001_752));
    // The five open a hole too wide for one ACK to list. The ACK stops
    // short of the first sequence it cannot list and the peer is not told
    // to stop.
    for packet in answers_to(&mut pair, (next + 402..next + 407).map(|seq| (seq, MTU))).await {
        assert_eq!(packet.ack, Some(next + 254));
        assert!(packet.delay.is_none_or(|delay| delay == 0));
        assert!(missing(&packet).into_iter().eq(next..next + 255));
    }
    let rx = &pair.a.flows.values().next().unwrap().rx;
    assert_eq!(rx.choke(), None);
    assert_eq!(holds(&pair), (1_001_752, 1_001_752 + 5 * FULL));
    // The reader's turn, then the missing run: the ACK covers the five.
    let mut bytes = vec![0; 136 + 512 * MTU];
    left.read_exact(&mut bytes).await.unwrap();
    for packet in answers_to(&mut pair, (next..next + 402).map(|seq| (seq, MTU))).await {
        assert_eq!(packet.ack, Some(next + 406));
        assert!(packet.nacks.is_empty());
        assert!(packet.delay.is_none_or(|delay| delay == 0));
    }
}

// Half a span the reader left unread is its own; a span released on top of
// it reaches the bound.
#[tokio::test]
async fn a_span_released_onto_half_a_span_unread_is_meant_to_choke() {
    for (unread, delay) in [(767, None), (768, Some(60_001)), (769, Some(60_001))] {
        let mut pair = roomy();
        let (_left, _right) = pair.connect().await;
        let first = pair.a.flows.values().next().unwrap().rx.next();
        let hole = first + unread;
        let end = hole + TAKEN;
        let held = (first..hole).chain(hole + 1..end).map(|seq| (seq, MTU));
        for packet in answers_to(&mut pair, held).await {
            assert_eq!((packet.ack, packet.delay), (Some(end - 1), None));
            assert_eq!(missing(&packet), [hole]);
        }
        for packet in answers_to(&mut pair, [(hole, MTU)]).await {
            assert_eq!((packet.ack, packet.delay), (Some(end - 1), delay));
            assert!(packet.nacks.is_empty());
        }
    }
}

// What waits behind a hole waits for the sender's repair. The reader has
// nothing to read, and the stream holds the span and no more.
#[tokio::test]
async fn a_span_ahead_of_a_hole_is_no_slow_reader_and_ends_there() {
    let mut pair = Pair::new();
    let (_left, _right) = pair.connect().await;
    let hole = pair.a.flows.values().next().unwrap().rx.next();
    let end = hole + TAKEN;
    for packet in answers_to(&mut pair, (hole + 1..end).map(|seq| (seq, MTU))).await {
        assert_eq!((packet.ack, packet.delay), (Some(end - 1), None));
        assert_eq!(missing(&packet), [hole]);
    }
    assert_eq!(holds(&pair), (0, 1_535 * FULL));
    // The next is past the span: dropped, and said so.
    for packet in answers_to(&mut pair, [(end, MTU)]).await {
        assert_eq!((packet.ack, packet.delay), (Some(end - 1), Some(65_535)));
        assert_eq!(missing(&packet), [hole]);
    }
    assert_eq!(holds(&pair), (0, 1_535 * FULL));
    assert!(holds(&pair).1 <= window::RECEIVE_BOUND);
}

// Reads that leave the receiver no more than half a span unread.
fn reads_to_reopen(sent: usize) -> usize {
    sent - window::RECEIVE_BOUND / 2 / FULL
}

// A choked Java sender sends only resends (Connection.java:244-247) and
// leaves the choke only on a packet whose delay is below 60 s
// (ConnectionPacketHandler.java:139-148). Neither a lost statement nor
// data that arrives shows the peer heard one, so seven packets state it,
// as Java's own receiver does (Connection.java:118, 403-423).
#[tokio::test]
async fn an_unchoke_is_stated_on_seven_packets_whatever_arrives() {
    for lost in [true, false] {
        let mut pair = Pair::new();
        let (mut left, mut right) = pair.connect().await;
        let (a, b) = (pair.a.local.hash(), pair.b.local.hash());
        let sent = fill_until_choked(&mut pair, &mut left).await;
        left.write_u8(99).await.unwrap();
        assert!(pair.a.output(&pair.env).await.unwrap().is_none());
        let mut bytes = vec![0; sent * MTU];
        right.read_exact(&mut bytes).await.unwrap();
        let delay = |out: &Outbound| {
            Decoded::standalone(&out.data, b, a, 1)
                .unwrap()
                .received
                .packet
                .delay
        };
        let resume = pair.b.output(&pair.env).await.unwrap().unwrap();
        assert_eq!(delay(&resume), Some(0));
        assert!(pair.b.output(&pair.env).await.unwrap().is_none());
        let at = pair.b.next_deadline().unwrap();
        assert_eq!(at, pair.env.now() + Duration::from_millis(500));
        let mut stated = 1;
        if lost {
            // Every statement is lost: each repeat goes alone.
            loop {
                let now = pair.env.now();
                let at = pair.b.next_deadline().unwrap();
                if at - now > Duration::from_secs(3) {
                    break;
                }
                pair.sim.advance(at - now);
                while let Some(out) = pair.b.output(&pair.env).await.unwrap() {
                    assert_eq!(delay(&out), Some(0));
                    stated += 1;
                }
            }
            assert_eq!(stated, 7);
            assert!(pair.b.flows.values().next().unwrap().resume_at.is_none());
            // Then the statements end: data the peer sends once its own
            // choke timer ends is acknowledged plainly.
            let at = pair.a.next_deadline().unwrap();
            pair.sim.advance(at - pair.env.now());
            assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
            pair.sim.advance(ACK_DELAY);
            let ack = pair.b.output(&pair.env).await.unwrap().unwrap();
            assert_eq!(delay(&ack), None);
        } else {
            pair.a.input(&mut pair.env, b, resume.data).await.unwrap();
            // Data in order does not end the statements: a choked Java
            // sender's resend arrives the same way.
            assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
            pair.sim.advance(ACK_DELAY);
            let ack = pair.b.output(&pair.env).await.unwrap().unwrap();
            assert_eq!(delay(&ack), Some(0));
            assert!(pair.b.flows.values().next().unwrap().resume_at.is_some());
        }
        assert_eq!(right.read_u8().await.unwrap(), 99);
    }
}

// A Java sender resends a packet at the third ACK that names it
// (PacketLocal.java:146-152), however close together they come, and cuts
// its window and doubles its timeout when it does (Connection.java:1716-1740).
const JAVA_FAST_RETRANSMIT: usize = 3;

// A send window that measured `rtt` on its opening packet.
fn measured(pair: &mut Pair, rtt: Duration) -> SendWindow {
    let mut tx = SendWindow::new();
    tx.remember(numbered(pair, 0), pair.env.now(), false);
    pair.sim.advance(rtt);
    tx.acknowledge(&ack_through(0, vec![]), pair.env.now())
        .unwrap();
    tx
}

// Runs `a`'s turn; returns what it sent, decoded, with the turn each took.
async fn sent_by_a(pair: &mut Pair) -> Vec<(Packet, u8)> {
    let (a, b) = (pair.a.local.hash(), pair.b.local.hash());
    let id = *pair.a.flows.keys().next().unwrap();
    pair.a.ready.push(id);
    let mut sent = Vec::new();
    while let Some(out) = pair.a.output(&pair.env).await.unwrap() {
        let packet = Decoded::standalone(&out.data, a, b, 1)
            .unwrap()
            .received
            .packet;
        sent.push((packet, out.turn));
    }
    sent
}

fn arrive(pair: &mut Pair, seq: u32) {
    let now = pair.env.now();
    let flow = pair.a.flows.values_mut().next().unwrap();
    flow.input(
        Packet {
            seq,
            // Java asks on nearly every packet of a full window
            // (Connection.java:425-432).
            delay: Some(0),
            ..Packet::default()
        },
        now,
        &pair.budget,
    )
    .unwrap();
}

#[tokio::test]
async fn a_reordered_flight_is_not_resent_by_java_and_a_loss_is_within_two_follows() {
    for lost in [false, true] {
        let mut pair = Pair::new();
        let (_left, _right) = pair.connect().await;
        let tx = measured(&mut pair, Duration::from_secs(1));
        let flow = pair.a.flows.values_mut().next().unwrap();
        flow.tx = tx;
        let follow = flow.tx.follow_delay();
        assert_eq!(follow, Duration::from_millis(120));
        // Packet 1 is overtaken by 2 to 9, which arrive 10 ms apart.
        let step = Duration::from_millis(10);
        let start = pair.env.now();
        let mut named = 0;
        let mut third = None;
        for seq in 2.. {
            if seq > 2 {
                pair.sim.advance(step);
            }
            arrive(&mut pair, seq);
            for (packet, _) in sent_by_a(&mut pair).await {
                named += usize::from(packet.nacks.iter().any(|n| n == 1));
                if named == JAVA_FAST_RETRANSMIT && third.is_none() {
                    third = Some(pair.env.now());
                }
            }
            if !lost && seq == 9 {
                break;
            }
            if third.is_some() {
                break;
            }
        }
        if lost {
            // Java's receiver reports a hole once per follow delay; so do we.
            assert_eq!(third, Some(start + follow * 2));
        } else {
            assert!(named < JAVA_FAST_RETRANSMIT, "{named}");
            pair.sim.advance(step);
            arrive(&mut pair, 1);
            let sent = sent_by_a(&mut pair).await;
            // The fill is reported at once.
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].0.ack, Some(9));
            assert!(sent[0].0.nacks.is_empty());
        }
    }
}

// i2pd moves its ACKs to the next outbound tunnel and the peer's next lease
// when a duplicate repeats the last packet in order, or one at or below the
// previous duplicate (Streaming.cpp:328-337).
#[tokio::test]
async fn a_resend_of_what_was_acknowledged_moves_the_acks_to_another_path() {
    let mut pair = Pair::new();
    let (_left, _right) = pair.connect().await;
    for seq in 1..=3 {
        arrive(&mut pair, seq);
    }
    let follow = pair.a.flows.values().next().unwrap().tx.follow_delay();
    pair.sim.advance(follow);
    let sent = sent_by_a(&mut pair).await;
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].1, 0);
    let mut turns = Vec::new();
    for dup in [2, 3, 1, 2] {
        arrive(&mut pair, dup);
        pair.sim.advance(follow);
        let sent = sent_by_a(&mut pair).await;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0.ack, Some(3));
        turns.push(sent[0].1);
    }
    assert_eq!(turns, [0, 1, 2, 2]);
}

// Each move of the ACK path is counted by the resend that made it.
#[tokio::test]
async fn a_move_of_the_ack_path_is_counted_by_the_resend_that_made_it() {
    use crate::events::AckMove;
    let mut pair = Pair::new();
    let (_left, mut right) = pair.connect().await;
    let peer = pair.b.local.hash();
    let mut sent = Vec::new();
    for byte in 1..=3 {
        right.write_u8(byte).await.unwrap();
        let out = pair.b.output(&pair.env).await.unwrap().unwrap();
        pair.a
            .input(&mut pair.env, peer, out.data.clone())
            .await
            .unwrap();
        sent.push(out.data);
    }
    stream_events(&pair.env);
    for dup in [2, 3, 1, 2] {
        pair.a
            .input(&mut pair.env, peer, sent[dup - 1].clone())
            .await
            .unwrap();
    }
    pair.sim.advance(tally::EVERY);
    while pair.a.output(&pair.env).await.unwrap().is_some() {}
    let moved: Vec<_> = stream_events(&pair.env)
        .into_iter()
        .filter(|event| matches!(event, Typed::AckMoved { .. }))
        .collect();
    assert_eq!(
        moved,
        [
            Typed::AckMoved {
                cause: AckMove::Last,
                count: 1
            },
            Typed::AckMoved {
                cause: AckMove::Earlier,
                count: 1
            },
        ]
    );
}

#[tokio::test]
async fn a_quiet_probe_asks_for_an_ack_at_once() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    right.write_all(b"partial").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    let heard = pair.env.now();
    let mut got = [0; 7];
    left.read_exact(&mut got).await.unwrap();
    let (a, b) = (pair.a.local.hash(), pair.b.local.hash());
    loop {
        while let Some(out) = pair.a.output(&pair.env).await.unwrap() {
            let packet = Decoded::standalone(&out.data, a, b, 1)
                .unwrap()
                .received
                .packet;
            if pair.env.now() >= heard + flow::QUIET {
                assert!(packet.seq > 0);
                // Java leaves a choke it still holds from us on this, too.
                assert_eq!(packet.delay, Some(0));
                return;
            }
        }
        let now = pair.env.now();
        let at = pair.a.next_deadline().unwrap();
        assert!(at > now);
        pair.sim.advance(at - now);
    }
}

#[tokio::test]
async fn data_is_acked_on_arrival_while_the_reader_takes_nothing() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let mut acks = Vec::new();
    for n in 0..64 {
        left.write_all(&[n as u8; MTU]).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        pair.sim.advance(ACK_DELAY);
        let mut acked = None;
        while let Some(out) = pair.b.output(&pair.env).await.unwrap() {
            let packet =
                Decoded::standalone(&out.data, pair.b.local.hash(), pair.a.local.hash(), 1)
                    .unwrap()
                    .received
                    .packet;
            assert!(packet.delay.is_none_or(|delay| delay < 60_000), "{n}");
            acked = packet.ack;
            let from = pair.b.local.hash();
            pair.a.input(&mut pair.env, from, out.data).await.unwrap();
        }
        acks.push(acked.unwrap());
    }
    assert!(
        acks.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "{acks:?}"
    );
}

#[tokio::test]
async fn a_full_queue_chokes_at_a_span_and_a_half_and_reopens_at_half_a_span() {
    let mut pair = roomy();
    let (mut left, mut right) = pair.connect().await;
    let sent = fill_until_choked(&mut pair, &mut left).await;
    assert_eq!(sent, 2_304);
    left.write_u8(99).await.unwrap();
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    let reopen = reads_to_reopen(sent);
    assert_eq!(sent - reopen, 768);
    for read in 1..=reopen {
        let mut packet = [0; MTU];
        right.read_exact(&mut packet).await.unwrap();
        assert_eq!(packet[0], (read - 1) as u8);
        let reply = pair.b.output(&pair.env).await.unwrap();
        assert_eq!(reply.is_some(), read == reopen, "{read}");
        if let Some(reply) = reply {
            pair.a
                .input(&mut pair.env, pair.b.local.hash(), reply.data)
                .await
                .unwrap();
        }
    }
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
}

#[test]
fn only_a_choke_stops_stream_sends() {
    let now = Pair::new().env.now();
    let mut tx = SendWindow::new();
    for (ms, ready) in [
        (1, true),
        (59_999, true),
        (60_000, false),
        (61_000, false),
        (0, true),
    ] {
        tx.acknowledge(
            &Packet {
                delay: Some(ms),
                ..Packet::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(tx.room(now), ready);
    }
}

#[tokio::test]
async fn inactive_streams_release_their_peer_slots() {
    let mut pair = Pair::new();
    let (_left, _right) = pair.connect().await;
    pair.sim.advance(IDLE);
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    assert!(pair.b.output(&pair.env).await.unwrap().is_none());
    assert!(pair.a.per_peer.is_empty());
    assert!(pair.b.incoming.is_empty());
    pair.a.cap = Some(256);
    let holds: Vec<_> = (0..PER_PEER)
        .map(|_| {
            pair.a
                .open(&mut pair.env, pair.remote.clone(), 0, 0)
                .unwrap()
        })
        .collect();
    assert!(matches!(
        pair.a.open(&mut pair.env, pair.remote.clone(), 0, 0),
        Err(Error::Full)
    ));
    pair.a.abandon(holds[0].0);
    assert!(
        pair.a
            .open(&mut pair.env, pair.remote.clone(), 0, 0)
            .is_ok()
    );
}

#[tokio::test]
async fn admitted_control_packets_progress_when_general_control_memory_is_full() {
    let mut pair = Pair::with_budget(Budget::configured(64).unwrap());
    let (mut left, _right) = pair.connect().await;
    left.write_u8(1).await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    pair.sim.advance(ACK_DELAY);
    let (opening, _handle) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 7, 8)
        .unwrap();
    let free = pair.budget.general_limit(Class::Control) - pair.budget.used(Class::Control);
    let _held = pair.budget.charge(Class::Control, free).unwrap();
    assert!(pair.budget.charge(Class::Control, 1).is_err());

    // No uncharged packet escapes even if all reserved slots are in use.
    // The pending ACK survives the failed admission.
    let mut held = vec![pair.b.transient.clone().unwrap(); TRANSIENT_SLOTS];
    assert!(matches!(
        once(pair.b.output(&pair.env)),
        Poll::Ready(Err(Error::Budget(_)))
    ));
    drop(held.pop().unwrap());

    // Hold the signed reset for a second stream's SYN until the original
    // stream has sent its FIN. Neither stream can release its reservation.
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    let reset = pair.b.output(&pair.env).await.unwrap().unwrap();
    assert!(once(left.shutdown()).is_pending());
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(matches!(once(left.shutdown()), Poll::Ready(Ok(()))));
    pair.a
        .input(&mut pair.env, pair.b.local.hash(), reset.data)
        .await
        .unwrap();
    assert_eq!(pair.a.completed(), Some(opening));
    assert!(matches!(
        pair.a.is_established(opening),
        Err(Error::Unknown)
    ));
}

#[tokio::test]
async fn waiting_for_control_memory_does_not_consume_a_stream_open() {
    let mut pair = Pair::new();
    let (_, _handle) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 0, 0)
        .unwrap();
    let hold = pair
        .budget
        .charge(
            Class::Control,
            pair.budget.limit(Class::Control) - pair.budget.used(Class::Control),
        )
        .unwrap();
    let mut output = Box::pin(pair.a.output(&pair.env));
    assert!(once(output.as_mut()).is_pending());
    drop(hold);
    assert!(output.await.unwrap().is_some());
}

#[tokio::test]
async fn delivers_both_directions_and_half_closes_without_losing_buffered_data() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    left.write_all(b"request").await.unwrap();
    assert!(once(left.flush()).is_pending());
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(matches!(once(left.flush()), Poll::Ready(Ok(()))));
    let mut buf = [0; 7];
    assert!(matches!(
        once(right.read_exact(&mut buf)),
        Poll::Ready(Ok(7))
    ));
    assert_eq!(&buf, b"request");
    assert!(once(left.shutdown()).is_pending());
    pair.sim.advance(ACK_DELAY);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(matches!(once(right.read(&mut buf)), Poll::Ready(Ok(0))));
    right.write_all(b"reply").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(matches!(once(left.read(&mut buf)), Poll::Ready(Ok(5))));
    assert_eq!(&buf[..5], b"reply");
}

#[tokio::test]
async fn lost_gap_reports_repeat_twice_and_stop_on_delivery_or_silence() {
    for fill_after in [0, 1, 2, 3] {
        let mut pair = Pair::new();
        let (mut left, mut right) = pair.connect().await;
        let a = pair.a.local.hash();
        let b = pair.b.local.hash();
        left.write_u8(1).await.unwrap();
        let missing = pair.a.output(&pair.env).await.unwrap().unwrap();
        for n in 2..=3 {
            left.write_u8(n).await.unwrap();
            assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        }
        for report in 0..=2 {
            if report > 0 {
                let delay = if report == 1 {
                    flow::GAP_REPEAT - ACK_DELAY
                } else {
                    flow::GAP_REPEAT * 2
                };
                assert_eq!(pair.b.next_deadline(), Some(pair.env.now() + delay));
                pair.sim.advance(delay);
            }
            let out = pair.b.output(&pair.env).await.unwrap().unwrap();
            let packet = Decoded::standalone(&out.data, b, a, 1)
                .unwrap()
                .received
                .packet;
            assert_eq!(packet.ack, Some(3));
            assert!(packet.nacks.iter().eq([1]));
            assert!(pair.b.output(&pair.env).await.unwrap().is_none());
            if report == fill_after {
                pair.b
                    .input(&mut pair.env, a, missing.data.clone())
                    .await
                    .unwrap();
                let out = pair.b.output(&pair.env).await.unwrap().unwrap();
                let packet = Decoded::standalone(&out.data, b, a, 1)
                    .unwrap()
                    .received
                    .packet;
                assert_eq!(packet.ack, Some(3));
                assert!(packet.nacks.is_empty());
                break;
            }
            if report == 0 {
                right.write_u8(4).await.unwrap();
                assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
                pair.sim.advance(ACK_DELAY);
                assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
                assert!(pair.b.output(&pair.env).await.unwrap().is_none());
            }
        }
        pair.sim.advance(flow::GAP_REPEAT * 8);
        assert!(pair.b.output(&pair.env).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn a_new_hole_and_the_last_fill_report_at_once_and_a_partial_fill_follows() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    let a = pair.a.local.hash();
    let b = pair.b.local.hash();
    let mut packets = Vec::new();
    for byte in 1..=4 {
        left.write_u8(byte).await.unwrap();
        packets.push(pair.a.output(&pair.env).await.unwrap().unwrap().data);
    }
    let follow = pair.b.flows.values().next().unwrap().tx.follow_delay();
    // Two out-of-order packets arrive in one pump turn.
    pair.b
        .input(&mut pair.env, a, packets[1].clone())
        .await
        .unwrap();
    for (index, missing, paced) in [
        (3, vec![1, 3], false),
        (0, vec![3], true),
        (2, vec![], false),
    ] {
        pair.b
            .input(&mut pair.env, a, packets[index].clone())
            .await
            .unwrap();
        if !missing.is_empty() {
            right.write_u8(9).await.unwrap();
        }
        let mut reverse = async |pair: &mut Pair| {
            // Reverse data carries no ACK while a hole is open.
            let data = pair.b.output(&pair.env).await.unwrap().unwrap();
            let reverse = Decoded::standalone(&data.data, b, a, 1)
                .unwrap()
                .received
                .packet;
            assert_eq!(reverse.ack, None);
            assert!(reverse.nacks.is_empty());
            pair.a.input(&mut pair.env, b, data.data).await.unwrap();
            assert!(matches!(once(left.read_u8()), Poll::Ready(Ok(9))));
        };
        if paced {
            reverse(&mut pair).await;
            assert!(pair.b.output(&pair.env).await.unwrap().is_none());
            pair.sim.advance(follow);
        }
        let ack = pair.b.output(&pair.env).await.unwrap().unwrap();
        let report = Decoded::standalone(&ack.data, b, a, 1)
            .unwrap()
            .received
            .packet;
        assert_eq!(report.seq, 0);
        assert_eq!(report.ack, Some(4));
        assert_eq!(report.nacks.iter().collect::<Vec<_>>(), missing);
        if !missing.is_empty() && !paced {
            reverse(&mut pair).await;
        }
        assert!(pair.b.output(&pair.env).await.unwrap().is_none());
    }
    for byte in 1..=4 {
        assert!(matches!(once(right.read_u8()), Poll::Ready(Ok(n)) if n == byte));
    }
}

#[tokio::test]
async fn holes_are_nacked_and_duplicates_never_reach_the_reader() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    for byte in 1..=3 {
        left.write_u8(byte).await.unwrap();
    }
    let counts = crate::driver::metrics::AddressBytes::default();
    let lost = pair
        .a
        .output_observed(&pair.env, |n| counts.stream_resend(n))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(counts.stream_resend_bytes(), 0);
    let peer = pair.a.local.hash();
    // The second byte arrives, and its ACK names the first missing.
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(once(right.read_u8()).is_pending());
    let resend = pair
        .a
        .output_observed(&pair.env, |n| counts.stream_resend(n))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resend.data, lost.data);
    assert_eq!(counts.stream_resend_bytes(), resend.data.len() as u64);
    pair.b
        .input(&mut pair.env, peer, resend.data)
        .await
        .unwrap();
    pair.b.input(&mut pair.env, peer, lost.data).await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    for byte in 1..=3 {
        assert!(matches!(once(right.read_u8()),Poll::Ready(Ok(b)) if b==byte));
    }
    assert!(once(right.read_u8()).is_pending());
}

#[tokio::test]
async fn a_peer_that_stops_acknowledging_is_given_up_on_without_spinning() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    left.write_all(b"never acknowledged").await.unwrap();
    let start = pair.env.now();
    let mut sent = 0;
    for turn in 0.. {
        assert!(turn < 64, "the stream spins");
        // The peer hears nothing more.
        while pair.a.output(&pair.env).await.unwrap().is_some() {
            sent += 1;
        }
        if let Poll::Ready(read) = once(left.read_u8()) {
            assert_eq!(read.unwrap_err().kind(), ErrorKind::TimedOut);
            break;
        }
        // Data in flight always has a timer, and never one backed off past
        // what i2pd allows itself.
        let now = pair.env.now();
        let at = pair.a.next_deadline().expect("a timer for the data");
        assert!(at > now && at - now <= window::MAX_BACKOFF);
        pair.sim.advance(at - now);
    }
    // The packet, then ten resends.
    assert_eq!(sent, 11);
    assert!(pair.env.now() - start <= window::MAX_BACKOFF * 10);
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    assert_eq!(pair.a.next_deadline(), None);
}

#[tokio::test]
async fn a_reader_whose_sender_goes_silent_asks_for_an_ack_and_times_out_before_idle() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    right.write_all(b"partial").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    let heard = pair.env.now();
    let mut got = [0; 7];
    left.read_exact(&mut got).await.unwrap();
    // The sender gives up without a RESET, as i2pd does, and hears nothing.
    let mut sent = 0;
    for turn in 0.. {
        assert!(turn < 64, "the stream spins");
        while pair.a.output(&pair.env).await.unwrap().is_some() {
            if pair.env.now() >= heard + flow::QUIET {
                sent += 1;
            }
        }
        if let Poll::Ready(read) = once(left.read_u8()) {
            assert_eq!(read.unwrap_err().kind(), ErrorKind::TimedOut);
            break;
        }
        let now = pair.env.now();
        let at = pair
            .a
            .next_deadline()
            .expect("a timer while data was heard");
        assert!(at > now);
        if now < heard + flow::QUIET {
            // Only the delayed ACK comes before the probe.
            assert!(at <= heard + flow::QUIET);
        }
        pair.sim.advance(at - now);
    }
    // The probe, then ten resends: ended well before `IDLE`.
    assert_eq!(sent, 11);
    assert!(pair.env.now() - heard <= flow::QUIET + window::MAX_BACKOFF * 10);
    assert!(pair.env.now() - heard < IDLE);
}

#[tokio::test]
async fn an_answered_probe_is_sent_once_and_idle_still_ends_an_unused_stream() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    right.write_all(b"partial").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    let heard = pair.env.now();
    let mut got = [0; 7];
    left.read_exact(&mut got).await.unwrap();
    let mut probes = 0;
    for turn in 0.. {
        assert!(turn < 64, "the streams spin");
        loop {
            let mut moved = false;
            while forward(&mut pair.env, &mut pair.a, &mut pair.b).await {
                moved = true;
                if pair.env.now() >= heard + flow::QUIET {
                    probes += 1;
                }
            }
            while forward(&mut pair.env, &mut pair.b, &mut pair.a).await {
                moved = true;
            }
            if !moved {
                break;
            }
        }
        if let Poll::Ready(read) = once(left.read_u8()) {
            assert_eq!(read.unwrap_err().kind(), ErrorKind::TimedOut);
            break;
        }
        let now = pair.env.now();
        let at = [pair.a.next_deadline(), pair.b.next_deadline()]
            .into_iter()
            .flatten()
            .min()
            .expect("an open stream keeps its idle timer");
        assert!(at > now);
        pair.sim.advance(at - now);
    }
    // The answer keeps the stream open; nothing used it, so it idles out.
    assert_eq!(probes, 1);
    assert!(pair.env.now() >= heard + flow::QUIET + IDLE);
}

#[tokio::test]
async fn lost_syn_retries_on_deadline_and_missing_listener_returns_signed_reset() {
    let mut pair = Pair::new();
    let (id, left) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 0, 0)
        .unwrap();
    let mut left = left.stream;
    let lost = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    pair.sim
        .advance(pair.a.next_deadline().unwrap() - pair.env.now());
    let sent = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert_eq!(sent.data, lost.data);
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), sent.data)
        .await
        .unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(pair.a.is_established(id).is_err());
    assert_eq!(pair.a.completed(), Some(id));
    assert_eq!(pair.a.completed(), None);
    assert!(
        matches!(once(left.read_u8()),Poll::Ready(Err(e)) if e.kind() == ErrorKind::ConnectionReset)
    );
}

#[tokio::test]
async fn cancelled_dials_reserve_completion_slots_until_drained() {
    let mut pair = Pair::new();
    let mut ids = Vec::new();
    for _ in 0..pair.a.limit() {
        let (id, stream) = pair
            .a
            .open(&mut pair.env, pair.remote.clone(), 0, 0)
            .unwrap();
        ids.push(id);
        drop(stream);
        assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    }
    assert!(matches!(
        pair.a.open(&mut pair.env, pair.remote.clone(), 0, 0),
        Err(Error::Budget(crate::budget::Error::Exhausted(
            Class::Streams
        )))
    ));
    for id in ids {
        assert_eq!(pair.a.completed(), Some(id));
        assert!(pair.a.is_established(id).is_err());
    }
    let (id, _stream) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 0, 0)
        .unwrap();
    pair.a.revoke();
    assert_eq!(pair.a.completed(), Some(id));
    assert_eq!(pair.a.completed(), None);
    assert!(pair.a.is_established(id).is_err());
}

#[tokio::test]
async fn slow_reader_stalls_sender_and_releasing_a_slot_wakes_the_driver() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    let sent = fill_until_choked(&mut pair, &mut left).await;
    for _ in 0..pipe::CHUNKS {
        assert!(matches!(once(left.write(b"x")), Poll::Ready(Ok(1))));
    }
    assert!(once(left.write(b"y")).is_pending());
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    for read in 0..reads_to_reopen(sent) {
        let mut packet = [0; MTU];
        assert!(matches!(
            once(right.read_exact(&mut packet)),
            Poll::Ready(Ok(_))
        ));
        assert_eq!(usize::from(packet[0]), read % 256);
    }
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(matches!(once(left.write(b"y")), Poll::Ready(Ok(1))));
}

#[tokio::test]
async fn a_missing_packet_can_unlock_the_receive_window_at_the_stream_limit() {
    let mut pair = Pair::with_budget(Budget::configured(64).unwrap());
    let (mut left, mut right) = pair.connect().await;
    let peer = pair.a.local.hash();
    left.write_all(&[1, 2]).await.unwrap();
    let first = pair.a.output(&pair.env).await.unwrap().unwrap();
    left.write_u8(3).await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    left.write_u8(4).await.unwrap();
    let last = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert!(once(right.read_u8()).is_pending());
    let free = pair.budget.limit(Class::Streams) - pair.budget.used(Class::Streams);
    let _held = pair.budget.charge(Class::Streams, free).unwrap();

    pair.b.input(&mut pair.env, peer, first.data).await.unwrap();
    // The hole closed, so its slot table went back to the budget.
    let _table = pair
        .budget
        .charge(Class::Streams, window::table_bytes(window::RECEIVE_SPAN))
        .unwrap();
    assert!(matches!(once(right.read_u8()), Poll::Ready(Ok(1))));
    // A partial read cannot release the stream's reserved packet.
    assert!(matches!(
        pair.b.input(&mut pair.env, peer, last.data.clone()).await,
        Err(Error::Budget(_))
    ));
    assert_eq!(
        pair.b.flows.values().next().unwrap().rx.ack(false).0,
        Some(2)
    );
    assert!(matches!(once(right.read_u8()), Poll::Ready(Ok(2))));
    pair.b.input(&mut pair.env, peer, last.data).await.unwrap();
    assert!(matches!(once(right.read_u8()), Poll::Ready(Ok(3))));
    assert!(matches!(once(right.read_u8()), Poll::Ready(Ok(4))));
}

#[tokio::test]
async fn flushing_a_cancelled_write_gives_up_its_place() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    let free = pair.budget.limit(Class::Streams) - pair.budget.used(Class::Streams);
    let _held = pair
        .budget
        .charge(Class::Streams, free - window::send_bytes())
        .unwrap();
    let last = pair
        .budget
        .charge(Class::Streams, window::send_bytes())
        .unwrap();
    assert!(once(left.write(b"x")).is_pending());
    drop(last);
    assert!(once(right.write(b"y")).is_pending());
    assert!(matches!(once(left.flush()), Poll::Ready(Ok(()))));
    assert!(matches!(once(right.write(b"y")), Poll::Ready(Ok(1))));
}

#[tokio::test]
async fn piggyback_ack_releases_capacity_before_admitting_the_reverse_payload() {
    for writer_waiting in [false, true] {
        let mut pair = Pair::new();
        let (mut left, mut right) = pair.connect().await;
        // Keep the reserved receive slot occupied by an unread prefix.
        right.write_u8(0).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
        left.write_u8(1).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        right.write_u8(2).await.unwrap();
        let reply = pair.b.output(&pair.env).await.unwrap().unwrap();
        let peer = pair.b.local.hash();
        let free = pair.budget.limit(Class::Streams) - pair.budget.used(Class::Streams);
        let pressure = pair.budget.charge(Class::Streams, free).unwrap();
        let mut table = Box::pin(
            pair.budget
                .wait(Class::Streams, window::table_bytes(window::WINDOW)),
        );
        if writer_waiting {
            assert!(once(left.write(b"x")).is_pending());
            assert!(once(table.as_mut()).is_pending());
        }
        // The ACK empties the send window. Waiters hold nothing, so the
        // reverse payload is admitted on the bytes it gave back.
        pair.a.input(&mut pair.env, peer, reply.data).await.unwrap();
        assert!(pair.a.flows.values().next().unwrap().tx.empty());
        if writer_waiting {
            // The writer, then the waiter queued after it.
            drop(pressure);
            assert!(matches!(once(left.write(b"x")), Poll::Ready(Ok(1))));
            assert!(matches!(once(table.as_mut()), Poll::Ready(Ok(_))));
        }
        assert!(matches!(once(left.read_u8()), Poll::Ready(Ok(0))));
        assert!(matches!(once(left.read_u8()), Poll::Ready(Ok(2))));
    }
}

#[tokio::test]
async fn acknowledgements_release_write_capacity_at_the_stream_budget_limit() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    left.write_u8(1).await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    let remaining = pair.budget.limit(Class::Streams) - pair.budget.used(Class::Streams);
    let _pressure = pair.budget.charge(Class::Streams, remaining).unwrap();
    assert!(once(left.write(b"x")).is_pending());
    pair.sim.advance(ACK_DELAY);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(matches!(once(left.write(b"x")), Poll::Ready(Ok(1))));
}

#[tokio::test]
async fn session_peer_is_checked_and_revoke_unblocks_io_returning_all_charges() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    left.write_u8(5).await.unwrap();
    let out = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert!(matches!(
        pair.b
            .input(&mut pair.env, DestHash::new([3; 32]), out.data.clone())
            .await,
        Err(Error::Peer)
    ));
    drop(out);
    assert!(once(right.read_u8()).is_pending());
    pair.a.revoke();
    pair.b.revoke();
    assert!(matches!(once(left.write(b"x")), Poll::Ready(Err(_))));
    assert!(matches!(once(right.read_u8()), Poll::Ready(Err(_))));
    drop((left, right));
    assert_eq!(pair.budget.used(Class::Streams), 0);
}

#[derive(Default)]
struct Wakes(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[tokio::test]
async fn a_reader_below_its_mark_holds_back_neither_acks_nor_the_sender() {
    const BLOCK: usize = 16 * 1024;
    const SENT: u8 = 4;
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    pair.b
        .flows
        .values()
        .next()
        .unwrap()
        .mail
        .set_read_mark(BLOCK);
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut buf = vec![0; BLOCK];
    let mut read = std::pin::pin!(right.read(&mut buf));
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let through = |pair: &Pair| pair.b.flows.values().next().unwrap().rx.ack(false).0;
    let start = through(&pair).unwrap();
    for n in 0..SENT {
        left.write_all(&[n; MTU]).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    }
    let end = start + u32::from(SENT);
    assert_eq!(through(&pair), Some(end));

    pair.sim.advance(ACK_DELAY);
    let mut acked = None;
    while let Some(out) = pair.b.output(&pair.env).await.unwrap() {
        let packet = Decoded::standalone(&out.data, pair.b.local.hash(), pair.a.local.hash(), 1)
            .unwrap()
            .received
            .packet;
        // Not choked: the queue is far from full.
        assert_ne!(packet.delay, Some(60_001));
        acked = acked.max(packet.ack);
        let peer = pair.b.local.hash();
        pair.a.input(&mut pair.env, peer, out.data).await.unwrap();
    }
    assert_eq!(acked, Some(end));
    assert!(pair.a.flows.values().next().unwrap().tx.empty());
    assert_eq!(wakes.0.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    left.write_all(&[SENT; MTU]).await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert_eq!(through(&pair), Some(end + 1));
}

/// Polls one read of `room` bytes with `wakes` as its waker.
fn poll_read(stream: &mut Stream, wakes: &Arc<Wakes>, room: usize) -> Poll<Vec<u8>> {
    use tokio::io::AsyncRead;
    let waker = Waker::from(wakes.clone());
    let mut bytes = vec![0; room];
    let mut into = tokio::io::ReadBuf::new(&mut bytes);
    std::pin::Pin::new(stream)
        .poll_read(&mut Context::from_waker(&waker), &mut into)
        .map(|read| {
            read.unwrap();
            into.filled().to_vec()
        })
}

fn woken(wakes: &Wakes) -> usize {
    wakes.0.load(std::sync::atomic::Ordering::Relaxed)
}

#[tokio::test]
async fn a_reader_held_below_its_mark_under_a_full_budget_takes_every_byte() {
    const BLOCK: usize = 16 * 1024;
    const SENT: u8 = 4;
    let mut pair = Pair::with_budget(Budget::configured(64).unwrap());
    let (mut left, mut right) = pair.connect().await;
    let peer = pair.a.local.hash();
    pair.b
        .flows
        .values()
        .next()
        .unwrap()
        .mail
        .set_read_mark(BLOCK);
    let wakes = Arc::new(Wakes::default());
    assert!(poll_read(&mut right, &wakes, BLOCK).is_pending());
    let mut sent = Vec::new();
    for n in 0..SENT {
        left.write_all(&[n; MTU]).await.unwrap();
        sent.push(pair.a.output(&pair.env).await.unwrap().unwrap().data);
    }
    let free = pair.budget.limit(Class::Streams) - pair.budget.used(Class::Streams);
    let _full = pair.budget.charge(Class::Streams, free).unwrap();

    // The first packet takes the stream's reserve and is held below the mark.
    pair.b
        .input(&mut pair.env, peer, sent[0].clone())
        .await
        .unwrap();
    assert_eq!(woken(&wakes), 0);
    let start = pair.env.now();
    let mut read = Vec::new();
    for (n, packet) in sent.iter().enumerate().skip(1) {
        pair.sim.advance(Duration::from_secs(60));
        // The next one finds no memory: the reader takes what it holds,
        // which gives back the reserve, and the resent packet is retained.
        assert!(matches!(
            pair.b.input(&mut pair.env, peer, packet.clone()).await,
            Err(Error::Budget(_))
        ));
        assert_eq!(woken(&wakes), n);
        let Poll::Ready(bytes) = poll_read(&mut right, &wakes, BLOCK) else {
            panic!("packet {n} left the reader parked");
        };
        read.extend(bytes);
        assert!(poll_read(&mut right, &wakes, BLOCK).is_pending());
        pair.b
            .input(&mut pair.env, peer, packet.clone())
            .await
            .unwrap();
    }
    // The last packet waits below the mark, as it should; a mark of one
    // hands it over.
    assert_eq!(woken(&wakes), sent.len() - 1);
    let flow = pair.b.flows.values().next().unwrap();
    flow.mail.set_read_mark(1);
    let Poll::Ready(bytes) = poll_read(&mut right, &wakes, BLOCK) else {
        panic!("the last packet left the reader parked");
    };
    read.extend(bytes);
    assert!(poll_read(&mut right, &wakes, BLOCK).is_pending());
    let expected: Vec<u8> = (0..SENT).flat_map(|n| [n; MTU]).collect();
    assert_eq!(read, expected);
    // Each delivery keeps the stream alive.
    let flow = pair.b.flows.values().next().unwrap();
    assert_eq!(flow.idle, pair.env.now() + IDLE);
    assert!(flow.idle > start + IDLE);
}

#[tokio::test]
async fn a_timed_out_stream_moved_to_its_next_path_keeps_its_reader_pressed() {
    use crate::tunnels::TunnelId;
    const BLOCK: usize = 16 * 1024;
    let via = [TunnelId::fixture(1), TunnelId::fixture(2)];
    let leases = [3, 4].map(|n| weaver_i2p_proto::lease::Lease {
        gateway: crate::RouterHash::new([n; 32]),
        tunnel: u32::from(n),
        expires: 600,
    });
    let grants = via.map(|id| (id, 64 * 1024));
    let mut pair = Pair::with_budget(Budget::configured(64).unwrap());
    let (mut left, mut right) = pair.connect().await;
    let peer = pair.a.local.hash();
    let mail = pair.b.flows.values().next().unwrap().mail.clone();
    mail.set_read_mark(BLOCK);
    let wakes = Arc::new(Wakes::default());
    assert!(poll_read(&mut right, &wakes, BLOCK).is_pending());
    // b's reply goes out on a path and is never answered.
    right.write_all(b"reply").await.unwrap();
    let route = |pair: &mut Pair| {
        let flow = pair.b.flows.values().next().unwrap();
        flow.lane.path.map(|path| (path.via, path.lease.tunnel))
    };
    let (_, token) = pair
        .b
        .output_routed(&pair.env, |_| {}, &via, &grants, 1, |_| &leases)
        .await
        .unwrap()
        .unwrap();
    token.unwrap().sent(pair.env.now());
    // The send's receipt arms the reply's resend.
    assert!(
        pair.b
            .output_routed(&pair.env, |_| {}, &via, &grants, 1, |_| &leases)
            .await
            .unwrap()
            .is_none()
    );
    let first = route(&mut pair).unwrap();
    let mut sent = Vec::new();
    for n in 0..2 {
        left.write_all(&[n; MTU]).await.unwrap();
        sent.push(pair.a.output(&pair.env).await.unwrap().unwrap().data);
    }
    let free = pair.budget.limit(Class::Streams) - pair.budget.used(Class::Streams);
    let _full = pair.budget.charge(Class::Streams, free).unwrap();
    pair.b
        .input(&mut pair.env, peer, sent[0].clone())
        .await
        .unwrap();
    assert!(matches!(
        pair.b.input(&mut pair.env, peer, sent[1].clone()).await,
        Err(Error::Budget(_))
    ));
    assert_eq!(woken(&wakes), 1);
    // The reply's first expiry is a tail probe on its path. It then times
    // out and is resent on the next tunnel and lease, which releases the
    // stream's old path, before the reader runs.
    let mut sends = 0;
    while route(&mut pair).unwrap() == first {
        let at = pair.b.next_deadline().expect("the reply's resend");
        pair.sim
            .advance(at.saturating_duration_since(pair.env.now()));
        // Each send's receipt arms the next expiry; an ACK owed to a may
        // leave first.
        while let Some((_, token)) = pair
            .b
            .output_routed(&pair.env, |_| {}, &via, &grants, 1, |_| &leases)
            .await
            .unwrap()
        {
            if let Some(token) = token {
                token.sent(pair.env.now());
                sends += 1;
            }
        }
    }
    assert_eq!(sends, 2);
    let moved = route(&mut pair).unwrap();
    assert!(moved.0 != first.0 && moved.1 != first.1);
    // The reader still takes what it holds, below its mark, and the reserve
    // it gives back retains the resent packet.
    let Poll::Ready(bytes) = poll_read(&mut right, &wakes, BLOCK) else {
        panic!("the moved stream left the reader parked");
    };
    assert_eq!(bytes, [0; MTU]);
    pair.b
        .input(&mut pair.env, peer, sent[1].clone())
        .await
        .unwrap();
}

/// What the sender sees while `size`-byte packets arrive one at a time and
/// the reader takes everything each time it wakes: for each arrival
/// whether the ACK is due at once and the queue full, then the delay of
/// each packet the receiver sends.
async fn sender_view(mark: usize, size: usize) -> Vec<(bool, bool, Vec<Option<u16>>)> {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    pair.b
        .flows
        .values()
        .next()
        .unwrap()
        .mail
        .set_read_mark(mark);
    let wakes = Arc::new(Wakes::default());
    assert!(poll_read(&mut right, &wakes, 64 * 1024).is_pending());
    let mut seen = woken(&wakes);
    let mut view = Vec::new();
    for n in 0..48 {
        left.write_all(&vec![n as u8; size]).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        let now = pair.env.now();
        let flow = pair.b.flows.values().next().unwrap();
        let arrival = (flow.ack == Some(now), flow.rx.blocked);
        if woken(&wakes) != seen {
            while poll_read(&mut right, &wakes, 64 * 1024).is_ready() {}
            seen = woken(&wakes);
        }
        pair.sim.advance(ACK_DELAY);
        let mut delays = Vec::new();
        while let Some(out) = pair.b.output(&pair.env).await.unwrap() {
            let packet =
                Decoded::standalone(&out.data, pair.b.local.hash(), pair.a.local.hash(), 1)
                    .unwrap()
                    .received
                    .packet;
            delays.push(packet.delay);
            let from = pair.b.local.hash();
            pair.a.input(&mut pair.env, from, out.data).await.unwrap();
        }
        view.push((arrival.0, arrival.1, delays));
    }
    view
}

#[tokio::test]
async fn a_reader_that_keeps_up_shows_the_sender_what_mark_one_would() {
    for size in [MTU, 1] {
        let baseline = sender_view(1, size).await;
        assert!(baseline.iter().all(|(_, full, _)| !full));
        for mark in [MTU, 16 * 1024, 31 * MTU + 1, pipe::MOST_MARK, usize::MAX] {
            assert_eq!(
                sender_view(mark, size).await,
                baseline,
                "mark {mark}, size {size}"
            );
        }
    }
}

#[tokio::test]
async fn a_packet_ahead_of_a_hole_refused_for_memory_hands_over_the_held_chunks() {
    const BLOCK: usize = 16 * 1024;
    let mut pair = Pair::with_budget(Budget::configured(64).unwrap());
    let (mut left, mut right) = pair.connect().await;
    let peer = pair.a.local.hash();
    pair.b
        .flows
        .values()
        .next()
        .unwrap()
        .mail
        .set_read_mark(BLOCK);
    let wakes = Arc::new(Wakes::default());
    assert!(poll_read(&mut right, &wakes, BLOCK).is_pending());
    let mut sent = Vec::new();
    for n in 0..3u8 {
        left.write_all(&[n; MTU]).await.unwrap();
        sent.push(pair.a.output(&pair.env).await.unwrap().unwrap().data);
    }
    let free = pair.budget.limit(Class::Streams) - pair.budget.used(Class::Streams);
    let _full = pair.budget.charge(Class::Streams, free).unwrap();
    pair.b
        .input(&mut pair.env, peer, sent[0].clone())
        .await
        .unwrap();
    assert_eq!(woken(&wakes), 0);
    // Ahead of the hole at the second packet and without memory: the reader
    // takes the first, and the reserve then takes the hole.
    assert!(matches!(
        pair.b.input(&mut pair.env, peer, sent[2].clone()).await,
        Err(Error::Budget(_))
    ));
    assert_eq!(woken(&wakes), 1);
    assert!(matches!(poll_read(&mut right, &wakes, BLOCK), Poll::Ready(b) if b == [0; MTU]));
    pair.b
        .input(&mut pair.env, peer, sent[1].clone())
        .await
        .unwrap();
    assert!(poll_read(&mut right, &wakes, BLOCK).is_pending());
}

#[tokio::test]
async fn unanswered_timeouts_walk_the_leases_and_tunnels_then_stay_on_the_one_that_answers() {
    // Lease numbers vary the pacer's tie order.
    for k in 0..16 {
        walk_leases([1 + 7 * k, 101 + 13 * k, 5001 + 29 * k]).await;
    }
}

async fn walk_leases(tunnels: [u32; 3]) {
    use crate::tunnels::TunnelId;
    use weaver_i2p_proto::lease::Lease;

    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    let via = [4, 5].map(TunnelId::fixture);
    let leases: [Lease; 3] = std::array::from_fn(|n| Lease {
        gateway: crate::RouterHash::new([30 + n as u8; 32]),
        tunnel: tunnels[n],
        expires: 600,
    });
    let grants = via.map(|id| (id, 4000));
    left.write_all(b"lost").await.unwrap();
    // Each send of the packet, by tunnel and lease. The one tail probe
    // goes on the path in use and moves nothing.
    let mut paths = Vec::new();
    loop {
        let probe = pair
            .a
            .flows
            .values()
            .next()
            .unwrap()
            .tx
            .repair(pair.env.now())
            .is_some_and(|r| r.cause == window::Cause::TailProbe);
        let next = pair
            .a
            .output_routed(&pair.env, |_| {}, &via, &grants, 1, |_| &leases)
            .await
            .unwrap();
        let Some((packet, token)) = next else {
            // The pacer spaces a repair after a loss.
            pair.sim
                .advance(pair.a.next_deadline().unwrap() - pair.env.now());
            continue;
        };
        let token = token.unwrap();
        let path = (token.path.via.get().get(), token.path.lease.tunnel);
        if probe {
            assert_eq!(paths.last(), Some(&path));
        } else {
            paths.push(path);
        }
        token.sent(pair.env.now());
        // Only the third lease delivers.
        if paths.len() == 3 {
            pair.b
                .input(&mut pair.env, pair.a.local.hash(), packet.data)
                .await
                .unwrap();
            break;
        }
        // Arm the timer from the completion, then let it fire.
        let idle = pair
            .a
            .output_routed(&pair.env, |_| {}, &via, &grants, 1, |_| &leases)
            .await
            .unwrap();
        assert!(idle.is_none());
        pair.sim
            .advance(pair.a.next_deadline().unwrap() - pair.env.now());
    }
    let tunnels: HashSet<_> = paths.iter().map(|p| p.0).collect();
    let tried: HashSet<_> = paths.iter().map(|p| p.1).collect();
    assert_eq!((tunnels.len(), tried.len()), (2, 3), "{paths:?}");
    assert!(paths.windows(2).all(|w| w[0].0 != w[1].0));
    let mut read = [0; 4];
    right.read_exact(&mut read).await.unwrap();
    pair.sim.advance(ACK_DELAY);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    // The answered path is kept for the next data.
    left.write_all(b"next").await.unwrap();
    let token = loop {
        let next = pair
            .a
            .output_routed(&pair.env, |_| {}, &via, &grants, 1, |_| &leases)
            .await
            .unwrap();
        match next {
            Some((_, token)) => break token.unwrap(),
            // The pacer spaces the next packet after the repairs.
            None => pair
                .sim
                .advance(pair.a.next_deadline().unwrap() - pair.env.now()),
        }
    };
    assert_eq!(
        (token.path.via.get().get(), token.path.lease.tunnel),
        paths[2]
    );
}

use crate::events::Stream as Typed;

fn stream_events(env: &SimEnv) -> Vec<Typed> {
    use crate::events::Event;
    env.events()
        .into_iter()
        .filter_map(|event| match event {
            Event::Stream(stream) => Some(stream),
            Event::Link(_)
            | Event::Reseed(_)
            | Event::NetDb(_)
            | Event::Build(_)
            | Event::Garlic(_)
            | Event::Inbound(_)
            | Event::Lease(_)
            | Event::Tunnel(_)
            | Event::Budget(_)
            | Event::Datagram(_) => None,
        })
        .collect()
}

#[tokio::test]
async fn stream_counts_cover_opens_resends_answers_requests_and_resets() {
    use crate::driver::metrics::AddressBytes;
    let mut pair = Pair::new();
    let (ours, theirs) = (
        Arc::new(AddressBytes::default()),
        Arc::new(AddressBytes::default()),
    );
    pair.a.count_into(ours.clone());
    pair.b.count_into(theirs.clone());
    pair.b.listen(8080).unwrap();
    let start = pair.env.now();
    let (id, left) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 3211, 8080)
        .unwrap();
    let mut left = left.stream;
    // The first SYN is lost; its timer sends it again.
    assert!(pair.a.output(&pair.env).await.unwrap().is_some());
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    let retry = pair.a.next_deadline().unwrap();
    pair.sim.advance(retry - pair.env.now());
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    let (_, _right) = pair.b.accept().unwrap();
    // The stream waited on its answer from its first SYN to the second.
    let opening = u64::try_from((retry - start).as_millis()).unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(pair.a.is_established(id).unwrap());
    let events = ours.stream_events();
    assert_eq!(
        (events.opened, events.syn_resends, events.answered),
        (1, 1, 1)
    );
    assert_eq!(events.first_answer.iter().sum::<u64>(), 1);
    // Opens, repeats and answers are in the address's status; only the
    // sender's timeout is reported, once the answer is heard.
    use crate::events::StreamSignal;
    assert_eq!(
        stream_events(&pair.env),
        [Typed::Signal {
            signal: StreamSignal::Timeout,
            count: 1
        }]
    );
    assert_eq!(theirs.stream_events().incoming_accepted, 1);
    // An answer is not an open of the peer's own.
    assert_eq!(theirs.stream_events().opened, 0);

    // The last queued byte asks for an ACK, which comes back alone.
    while forward(&mut pair.env, &mut pair.a, &mut pair.b).await {}
    left.write_u8(7).await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert_eq!(ours.stream_events().ack_requests, 1);
    let acks = theirs.stream_events().standalone_acks;
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert_eq!(theirs.stream_events().standalone_acks, acks + 1);

    // With no listener the peer refuses an open with a reset.
    pair.b.close_listener();
    let (refused, _handle) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 3211, 8080)
        .unwrap();
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(pair.a.is_established(refused).is_err());
    use crate::events::{OpenFailure, ResetCause};
    // The peer had reported nothing yet; ours waits out its interval.
    assert_eq!(
        stream_events(&pair.env),
        [Typed::ResetSent {
            cause: ResetCause::Refused,
            count: 1
        }]
    );
    pair.sim.advance(tally::EVERY);
    while pair.a.output(&pair.env).await.unwrap().is_some() {}
    assert_eq!(
        stream_events(&pair.env),
        [
            Typed::OpenFailed {
                cause: OpenFailure::Reset,
                count: 1
            },
            Typed::ResetReceived { count: 1 },
            Typed::Held {
                limit: crate::events::SendLimit::Opening,
                ms: opening,
            },
        ]
    );
    // Nothing moved since: nothing more is sent.
    pair.sim.advance(tally::EVERY);
    while pair.a.output(&pair.env).await.unwrap().is_some() {}
    assert_eq!(stream_events(&pair.env), []);
    let theirs = theirs.stream_events();
    assert_eq!((theirs.incoming_refused, theirs.resets_sent), (1, 1));
    let ours = ours.stream_events();
    assert_eq!((ours.opened, ours.resets_received), (2, 1));
}

#[tokio::test]
async fn a_destination_turns_live_with_its_first_stream_and_idle_with_its_last() {
    let mut pair = Pair::new();
    let first = pair.connect().await;
    let second = pair.connect().await;
    let (a, b) = (pair.a.local.hash(), pair.b.local.hash());
    assert_eq!(pair.a.peer_changes(), Some((b, Liveness::First)));
    assert_eq!(pair.a.peer_changes(), None);
    assert_eq!(pair.b.peer_changes(), Some((a, Liveness::First)));
    assert_eq!(pair.b.peer_changes(), None);
    drop((first, second));
    let ids: Vec<_> = pair.a.flows.keys().copied().collect();
    for id in ids {
        pair.a.remove(id, StreamEnd::Closed);
    }
    assert_eq!(pair.a.peer_changes(), Some((b, Liveness::Last)));
    assert_eq!(pair.a.peer_changes(), None);
    // A change undone before it is taken leaves nothing; one made again
    // after that is taken once.
    for _ in 0..3 {
        let (id, _handle) = pair
            .a
            .open(&mut pair.env, pair.remote.clone(), 0, 0)
            .unwrap();
        pair.a.remove(id, StreamEnd::Aborted);
    }
    assert_eq!(pair.a.peer_changes(), None);
    let (_id, _handle) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 0, 0)
        .unwrap();
    pair.a.revoke();
    assert_eq!(pair.a.peer_changes(), None);
    assert_eq!(pair.a.peer_changes.order.len(), 0);
}

#[tokio::test]
async fn an_idle_stream_holds_its_own_state_and_nothing_up_front() {
    let mut pair = Pair::new();
    let used = |pair: &Pair| {
        (
            pair.budget.used(Class::Streams),
            pair.budget.used(Class::Control),
        )
    };
    let before = used(&pair);
    let first = pair.connect().await;
    let one = used(&pair);
    // Each end holds one stream, its destination's only one. The first
    // stream on each end brings its address's transient slots and reserve.
    let slots = TRANSIENT_SLOTS * ACK_BYTES + window::RESERVE_SLOTS * window::PACKET_BYTES;
    assert_eq!(one.0 - before.0, 2 * IDLE_STREAM_BYTES);
    assert_eq!(one.1 - before.1, 2 * (FIN_BYTES + slots));
    let second = pair.connect().await;
    let two = used(&pair);
    assert_eq!(two.0 - one.0, 2 * (IDLE_STREAM_BYTES - PEER_BYTES));
    assert_eq!(two.1 - one.1, 2 * FIN_BYTES);
    // A destination reserves its entries only: its lookup and kept
    // leases are charged while they are held.
    const { assert!(PEER_BYTES <= 1024) };
    const { assert!(IDLE_STREAM_BYTES <= 5 * 1024) };
    drop((first, second));
}

#[tokio::test]
async fn the_transient_slots_and_reserve_are_held_from_the_first_stream_to_the_last() {
    let mut pair = Pair::new();
    let control = |pair: &Pair| pair.budget.used(Class::Control);
    let before = control(&pair);
    assert!(pair.a.transient.is_none() && pair.a.reserve.is_empty());
    let (first, _a) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 0, 0)
        .unwrap();
    let one = control(&pair);
    let (second, _b) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 0, 0)
        .unwrap();
    let slots = TRANSIENT_SLOTS * ACK_BYTES + window::RESERVE_SLOTS * window::PACKET_BYTES;
    assert!(one - before >= slots);
    assert_eq!(control(&pair) - one, one - before - slots);
    pair.a.remove(first, StreamEnd::Aborted);
    assert!(pair.a.transient.is_some() && !pair.a.reserve.is_empty());
    pair.a.remove(second, StreamEnd::Aborted);
    assert!(pair.a.transient.is_none() && pair.a.reserve.is_empty());
    assert_eq!(control(&pair), before);
}

#[tokio::test]
async fn an_open_that_fails_after_its_slots_gives_them_back() {
    let mut pair = Pair::new();
    let before = pair.budget.used(Class::Control);
    let fill = pair
        .budget
        .charge(
            Class::Streams,
            pair.budget.general_limit(Class::Streams) - pair.budget.used(Class::Streams),
        )
        .unwrap();
    assert!(
        pair.a
            .open(&mut pair.env, pair.remote.clone(), 0, 0)
            .is_err()
    );
    assert!(pair.a.transient.is_none() && pair.a.reserve.is_empty());
    assert_eq!(pair.budget.used(Class::Control), before);
    drop(fill);
    assert!(
        pair.a
            .open(&mut pair.env, pair.remote.clone(), 0, 0)
            .is_ok()
    );
}

#[tokio::test]
async fn an_incoming_syn_that_fails_after_its_slots_gives_them_back() {
    let mut pair = Pair::new();
    pair.b.listen(8080).unwrap();
    let (_, _left) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 3211, 8080)
        .unwrap();
    let syn = pair.a.output(&pair.env).await.unwrap().unwrap();
    let before = pair.budget.used(Class::Control);
    let fill = pair
        .budget
        .charge(
            Class::Streams,
            pair.budget.general_limit(Class::Streams) - pair.budget.used(Class::Streams),
        )
        .unwrap();
    let from = pair.a.local.hash();
    assert!(pair.b.input(&mut pair.env, from, syn.data).await.is_err());
    assert_eq!(pair.b.stream_count(), 0);
    assert!(pair.b.transient.is_none() && pair.b.reserve.is_empty());
    assert_eq!(pair.budget.used(Class::Control), before);
    drop(fill);
}

#[tokio::test]
async fn a_lookup_is_charged_while_streams_wait_on_it_and_a_refused_one_closes_no_stream() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let peer = pair.b.local.hash();
    let held = |pair: &Pair| pair.budget.used(Class::Streams);
    left.write_all(b"one").await.unwrap();
    let queued = held(&pair);
    // No live lease: the stream waits on a lookup, charged while it waits.
    assert!(pair.routed(true, 1).await.is_none());
    assert_eq!(pair.a.take_lookup(), Some(peer));
    assert_eq!(held(&pair), queued + scheduler::LOOKUP_BYTES);
    pair.a.leases_changed(peer);
    assert_eq!(held(&pair), queued);
    // Refused, no lookup is made; the stream stays and asks again.
    let fill = pair
        .budget
        .charge(
            Class::Streams,
            pair.budget.general_limit(Class::Streams) - held(&pair),
        )
        .unwrap();
    assert!(pair.routed(true, 1).await.is_none());
    assert_eq!(pair.a.take_lookup(), None);
    assert_eq!(pair.a.stream_count(), 1);
    assert_eq!(pair.a.next_deadline(), Some(pair.env.now() + TABLE_RETRY));
    drop(fill);
    pair.sim.advance(TABLE_RETRY);
    assert!(pair.routed(true, 1).await.is_none());
    assert_eq!(pair.a.take_lookup(), Some(peer));
    assert_eq!(held(&pair), queued + scheduler::LOOKUP_BYTES);
    // The lease arrives and the data leaves; the lookup's charge with it.
    pair.a.leases_changed(peer);
    let (_, dispatch) = pair.routed(true, 600).await.unwrap();
    assert_eq!(dispatch.unwrap().path.lease.expires, 600);
    assert_eq!(pair.a.scheduler.lookups(), 0);
}

#[tokio::test]
async fn the_open_past_the_limit_is_refused_by_the_budget_and_open_streams_go_on() {
    let mut pair = Pair::new();
    let mut connected = vec![pair.connect().await, pair.connect().await];
    let mut dialing = Vec::new();
    while pair.a.stream_count() < pair.a.limit() {
        let (_, handle) = pair
            .a
            .open(&mut pair.env, pair.remote.clone(), 0, 0)
            .unwrap();
        dialing.push(handle);
    }
    assert!(matches!(
        pair.a.open(&mut pair.env, pair.remote.clone(), 0, 0),
        Err(Error::Budget(crate::budget::Error::Exhausted(
            Class::Streams
        )))
    ));
    assert_eq!(pair.a.stream_count(), pair.a.limit());
    for (left, _) in &mut connected {
        left.write_u8(7).await.unwrap();
    }
    while forward(&mut pair.env, &mut pair.a, &mut pair.b).await {}
    for (_, right) in &mut connected {
        assert!(matches!(once(right.read_u8()), Poll::Ready(Ok(7))));
    }
    assert_eq!(pair.a.stream_count(), pair.a.limit());
    drop(dialing);
}

/// A destination of its own for each `index`.
fn destination(index: u32) -> Bytes {
    let mut seed = [7; 32];
    seed[..4].copy_from_slice(&index.to_le_bytes());
    let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
    let mut dest = vec![9; 391];
    dest[352..384].copy_from_slice(key.public_key().as_ref());
    dest[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    dest.into()
}

#[tokio::test]
async fn a_second_address_shrinks_room_for_new_streams_and_closes_none() {
    // The configured budget: under plain shares the Control class, holding
    // each opening stream's signed packet, binds before the stream limit.
    let mut pair = Pair::with_budget(Budget::configured(64).unwrap());
    pair.a.cap = None;
    let _first = pair.budget.address();
    let alone = pair.a.limit();
    let mut handles = Vec::new();
    let open = |pair: &mut Pair, index: u32| {
        pair.a
            .open(&mut pair.env, destination(index), 0, 0)
            .map(|(_, handle)| handle)
    };
    let held = alone * 3 / 4;
    for index in 0..held as u32 {
        handles.push(open(&mut pair, index).unwrap());
    }

    let _second = pair.budget.address();
    let shared = pair.a.limit();
    assert_eq!(shared, alone / 2);
    assert!(held > shared);
    // Every stream stays; none is admitted above the new share.
    assert_eq!(pair.a.stream_count(), held);
    assert!(matches!(
        open(&mut pair, u32::MAX),
        Err(Error::Budget(crate::budget::Error::Exhausted(
            Class::Streams
        )))
    ));
    assert_eq!(pair.a.stream_count(), held);

    // Below the share again, it admits.
    handles.truncate(shared - 1);
    while pair.a.output(&pair.env).await.unwrap().is_some() {}
    while pair.a.completed().is_some() {}
    assert_eq!(pair.a.stream_count(), shared - 1);
    handles.push(open(&mut pair, u32::MAX).unwrap());
    assert!(matches!(
        open(&mut pair, u32::MAX - 1),
        Err(Error::Budget(crate::budget::Error::Exhausted(
            Class::Streams
        )))
    ));
}

#[tokio::test]
async fn paced_data_waits_for_a_session_being_opened_without_a_lookup() {
    let via = [crate::tunnels::TunnelId::fixture(1)];
    let grants = [(via[0], 8192)];
    let leases = [weaver_i2p_proto::lease::Lease {
        gateway: crate::RouterHash::new([3; 32]),
        tunnel: 9,
        expires: 600,
    }];
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let peer = pair.a.flows.values().next().unwrap().peer;
    left.write_all(&[1; MTU]).await.unwrap();
    assert!(
        pair.a
            .output_on(
                &pair.env,
                |_| panic!(),
                &via,
                &grants,
                1,
                |_| Remote::Opening
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(pair.a.take_lookup().is_none());
    // The session is open: the packet goes at once.
    pair.a.leases_changed(peer);
    let (_, token) = pair
        .a
        .output_routed(&pair.env, |_| panic!(), &via, &grants, 1, |_| &leases)
        .await
        .unwrap()
        .unwrap();
    token.unwrap().sent(pair.env.now());
}

#[tokio::test]
async fn streams_count_paths_taken_and_lost_and_time_held_by_each_limit() {
    use crate::events::{PathChange, SendLimit};
    let via = [crate::tunnels::TunnelId::fixture(1)];
    let grants = [(via[0], 8192)];
    let leases = [weaver_i2p_proto::lease::Lease {
        gateway: crate::RouterHash::new([3; 32]),
        tunnel: 9,
        expires: 600,
    }];
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    let mut seen = stream_events(&pair.env);
    left.write_all(&[1; MTU]).await.unwrap();
    let (_, token) = pair
        .a
        .output_routed(&pair.env, |_| panic!(), &via, &grants, 1, |_| &leases)
        .await
        .unwrap()
        .unwrap();
    token.unwrap().sent(pair.env.now());
    // The peer's lease is gone before the next packet.
    left.write_all(&[2; MTU]).await.unwrap();
    let lost = pair.env.now();
    assert!(
        pair.a
            .output_routed(&pair.env, |_| panic!(), &via, &grants, 1, |_| &[])
            .await
            .unwrap()
            .is_none()
    );
    seen.extend(stream_events(&pair.env));
    // It comes back, and the stream takes it at its next lookup.
    let token = loop {
        pair.sim
            .advance(pair.a.next_deadline().unwrap() - pair.env.now());
        if let Some((_, Some(token))) = pair
            .a
            .output_routed(&pair.env, |_| {}, &via, &grants, 1, |_| &leases)
            .await
            .unwrap()
        {
            break token;
        }
    };
    let back = pair.env.now();
    token.sent(back);
    seen.extend(stream_events(&pair.env));
    pair.sim.advance(tally::EVERY);
    while pair.a.output(&pair.env).await.unwrap().is_some() {}
    seen.extend(stream_events(&pair.env));
    let mut paths = [0; 2];
    for event in &seen {
        if let Typed::Path { change, count } = event {
            paths[*change as usize] += count;
        }
    }
    assert_eq!(
        (
            paths[PathChange::Chosen as usize],
            paths[PathChange::Left as usize]
        ),
        (2, 1),
        "{seen:?}"
    );
    // The stream waited on a path from the loss to its return.
    let held: u64 = seen
        .iter()
        .filter_map(|event| match event {
            Typed::Held {
                limit: SendLimit::Path,
                ms,
            } => Some(*ms),
            _ => None,
        })
        .sum();
    assert_eq!(
        held,
        u64::try_from((back - lost).as_millis()).unwrap(),
        "{seen:?}"
    );
}

#[tokio::test]
async fn streams_that_close_give_back_their_charge_and_their_tables_room() {
    let mut pair = Pair::new();
    pair.a.cap = None;
    let used = |pair: &Pair| {
        (
            pair.budget.used(Class::Streams),
            pair.budget.used(Class::Control),
        )
    };
    let (before, room) = (used(&pair), pair.a.room());
    let mut handles = Vec::new();
    for index in 0..1000 {
        let (_, handle) = pair
            .a
            .open(&mut pair.env, destination(index), 0, 0)
            .unwrap();
        handles.push(handle);
    }
    while pair.a.output(&pair.env).await.unwrap().is_some() {}
    let full = pair.a.room();
    assert!(full >= 1000 * 4, "{full}");
    assert!(used(&pair).0 > before.0);
    drop(handles);
    while pair.a.output(&pair.env).await.unwrap().is_some() {}
    while pair.a.completed().is_some() {}
    while pair.a.peer_changes().is_some() {}
    assert_eq!(pair.a.stream_count(), 0);
    assert_eq!(used(&pair), before);
    // Each table keeps at most its floor once empty.
    assert!(
        pair.a.room() <= room + 16 * shrink::FLOOR,
        "{} of {full}, idle {room}",
        pair.a.room()
    );
}

// What a dial sends first: a BitTorrent handshake's length.
const FIRST: &[u8; 68] = &[0x13; 68];

// The SYN `out` carries, decoded as the peer reads it.
fn syn_of(pair: &Pair, out: &Outbound) -> Packet {
    let packet = Decoded::standalone(&out.data, pair.a.local.hash(), pair.b.local.hash(), 1)
        .unwrap()
        .received
        .packet;
    assert!(packet.syn);
    packet
}

// Reads what `right` holds now, without waiting.
fn held(right: &mut Stream) -> Vec<u8> {
    let mut got = Vec::new();
    let mut buf = [0; 256];
    while let Poll::Ready(Ok(n)) = once(right.read(&mut buf)) {
        if n == 0 {
            break;
        }
        got.extend_from_slice(&buf[..n]);
    }
    got
}

#[tokio::test]
async fn the_first_bytes_ride_the_syn_once_and_a_resent_syn_carries_them_again() {
    let mut pair = Pair::new();
    pair.b.listen(8080).unwrap();
    let (id, left) = pair
        .a
        .open_with(
            &mut pair.env,
            pair.remote.clone(),
            3211,
            8080,
            Bytes::from_static(FIRST),
        )
        .unwrap();
    let mut left = left.stream;
    let first = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert_eq!(syn_of(&pair, &first).payload, &FIRST[..]);
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    let flight = pair.a.flows[&id].tx.flight();
    assert_eq!(flight, pacing::cost(first.data.len()));
    pair.sim
        .advance(pair.a.next_deadline().unwrap() - pair.env.now());
    let resent = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert_eq!(resent.data, first.data);
    assert_eq!(pair.a.flows[&id].tx.flight(), flight);
    assert_eq!(pair.a.flows[&id].sent_bytes, FIRST.len() as u64);
    // Both copies arrive: the peer has the first bytes once.
    for copy in [first, resent] {
        pair.b
            .input(&mut pair.env, pair.a.local.hash(), copy.data)
            .await
            .unwrap();
    }
    let (_, right) = pair.b.accept().unwrap();
    let mut right = right.stream;
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(pair.a.is_established(id).unwrap());
    left.write_all(b"next").await.unwrap();
    while forward(&mut pair.env, &mut pair.a, &mut pair.b).await {}
    let mut want = FIRST.to_vec();
    want.extend_from_slice(b"next");
    assert_eq!(held(&mut right), want);
}

#[tokio::test]
async fn the_first_bytes_are_delivered_once_when_the_answer_beats_the_resend() {
    let mut pair = Pair::new();
    pair.b.listen(8080).unwrap();
    let (id, left) = pair
        .a
        .open_with(
            &mut pair.env,
            pair.remote.clone(),
            3211,
            8080,
            Bytes::from_static(FIRST),
        )
        .unwrap();
    let mut left = left.stream;
    let syn = pair.a.output(&pair.env).await.unwrap().unwrap();
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), syn.data.clone())
        .await
        .unwrap();
    let (_, right) = pair.b.accept().unwrap();
    let mut right = right.stream;
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(pair.a.is_established(id).unwrap());
    // The answer came first: no SYN goes again, and a late copy of the
    // first one delivers nothing more.
    if let Some(deadline) = pair.a.next_deadline() {
        pair.sim.advance(deadline - pair.env.now());
    }
    while let Some(out) = pair.a.output(&pair.env).await.unwrap() {
        let packet = Decoded::standalone(&out.data, pair.a.local.hash(), pair.b.local.hash(), 1)
            .unwrap()
            .received
            .packet;
        assert!(!packet.syn);
        pair.b
            .input(&mut pair.env, pair.a.local.hash(), out.data)
            .await
            .unwrap();
    }
    pair.b
        .input(&mut pair.env, pair.a.local.hash(), syn.data)
        .await
        .unwrap();
    left.write_all(b"next").await.unwrap();
    while forward(&mut pair.env, &mut pair.a, &mut pair.b).await {}
    let mut want = FIRST.to_vec();
    want.extend_from_slice(b"next");
    assert_eq!(held(&mut right), want);
    assert_eq!(pair.a.flows[&id].sent_bytes, (FIRST.len() + 4) as u64);
}
