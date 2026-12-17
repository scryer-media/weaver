// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::task::{Context, Poll, Waker};

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::sim::{SimEnv, Simulation};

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
    let streams = Streams::new(
        dest.clone(),
        Zeroizing::new([seed; 32]),
        budget.clone(),
        workers.clone(),
        Generation(1),
        4,
    )
    .unwrap();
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
        let sim = Simulation::new(UNIX_EPOCH);
        let env = sim.env(123);
        let budget = Budget::new(64).unwrap();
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
        let (id, mut left) = self
            .a
            .open(&mut self.env, self.remote.clone(), 3211, 8080)
            .unwrap();
        assert!(!self.a.is_established(id).unwrap());
        assert_eq!(self.a.completed(), None);
        assert!(once(left.write(b"blocked")).is_pending());
        assert!(forward(&mut self.env, &mut self.a, &mut self.b).await);
        let (peer, right) = self.b.accept().unwrap();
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
async fn holes_are_nacked_and_duplicates_never_reach_the_reader() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    for byte in 1..=3 {
        left.write_u8(byte).await.unwrap();
    }
    let lost = pair.a.output(&pair.env).await.unwrap().unwrap();
    let peer = pair.a.local.hash();
    for _ in 0..2 {
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    }
    assert!(once(right.read_u8()).is_pending());
    let resend = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert_eq!(resend.data, lost.data);
    pair.b
        .input(&mut pair.env, peer, resend.data)
        .await
        .unwrap();
    pair.b.input(&mut pair.env, peer, lost.data).await.unwrap();
    for byte in 1..=3 {
        assert!(matches!(once(right.read_u8()),Poll::Ready(Ok(b)) if b==byte));
    }
    assert!(once(right.read_u8()).is_pending());
}

#[tokio::test]
async fn lost_syn_retries_on_deadline_and_missing_listener_returns_signed_reset() {
    let mut pair = Pair::new();
    let (id, mut left) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 0, 0)
        .unwrap();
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
    for _ in 0..pair.a.limit {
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
        Err(Error::Full)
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
    for byte in 0..pipe::CHUNKS {
        left.write_u8(byte as u8).await.unwrap();
        assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
        pair.sim.advance(ACK_DELAY);
        assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    }
    for _ in 0..pipe::CHUNKS {
        assert!(matches!(once(left.write(b"x")), Poll::Ready(Ok(1))));
    }
    assert!(once(left.write(b"y")).is_pending());
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    assert!(matches!(once(right.read_u8()), Poll::Ready(Ok(0))));
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(forward(&mut pair.env, &mut pair.a, &mut pair.b).await);
    assert!(matches!(once(left.write(b"y")), Poll::Ready(Ok(1))));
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
