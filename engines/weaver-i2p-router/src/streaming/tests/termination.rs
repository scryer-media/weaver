// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

async fn next_repair(pair: &mut Pair) -> Option<Outbound> {
    assert!(pair.a.output(&pair.env).await.unwrap().is_none());
    let at = pair.a.next_deadline().expect("outstanding segment");
    pair.sim.advance(at - pair.env.now());
    pair.a.output(&pair.env).await.unwrap()
}

#[tokio::test]
async fn dropped_fin_and_lost_final_ack_are_repaired_without_duplicate_delivery() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    assert!(once(left.shutdown()).is_pending());
    let fin = pair.a.output(&pair.env).await.unwrap().unwrap();
    assert!(matches!(once(left.shutdown()), Poll::Ready(Ok(()))));
    let mut buf = [0; 8];
    assert!(once(right.read(&mut buf)).is_pending());
    for lost_ack in [true, false] {
        let retry = next_repair(&mut pair).await.unwrap();
        assert_eq!(retry.data, fin.data);
        pair.b
            .input(&mut pair.env, pair.a.local.hash(), retry.data)
            .await
            .unwrap();
        assert!(matches!(once(right.read(&mut buf)), Poll::Ready(Ok(0))));
        let ack = pair.b.output(&pair.env).await.unwrap().unwrap();
        if !lost_ack {
            pair.a
                .input(&mut pair.env, pair.b.local.hash(), ack.data)
                .await
                .unwrap();
        }
    }
    assert!(pair.a.flows.values().next().unwrap().tx.empty());
    right.write_all(b"reply").await.unwrap();
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    assert!(matches!(once(left.read(&mut buf)), Poll::Ready(Ok(5))));
    assert_eq!(&buf[..5], b"reply");
}

// Decodes what `a` sent, verifying a signed packet with a's key.
fn acks_of(pair: &Pair, out: &Outbound) -> Packet {
    let (a, b) = (pair.a.local.hash(), pair.b.local.hash());
    let key = pair.b.flows.values().next().map(|flow| &flow.verifier);
    wire::decode(&out.data)
        .unwrap()
        .verify(a, b, key, 1)
        .unwrap()
        .packet
}

// The CLOSE an i2pd responder sends when it sent nothing before it:
// flags 0x000a (CLOSE, SIGNED), sequence 0, no payload.
#[tokio::test]
async fn a_signed_close_numbered_zero_answers_an_opening_stream_and_is_acknowledged() {
    let mut pair = Pair::new();
    let (id, left) = pair
        .a
        .open(&mut pair.env, pair.remote.clone(), 3211, 8080)
        .unwrap();
    let mut left = left.stream;
    let _syn = pair.a.output(&pair.env).await.unwrap().unwrap();
    let close = Packet {
        send_id: id,
        receive_id: 77,
        ack: Some(0),
        close: true,
        ..Packet::default()
    };
    let data = pair
        .b
        .local
        .encode(&close, pair.a.local.hash(), 8080, 3211, 2)
        .unwrap();
    let peer = pair.b.local.hash();
    pair.a
        .input(&mut pair.env, peer, data.clone())
        .await
        .unwrap();
    assert!(pair.a.is_established(id).unwrap());
    assert_eq!(pair.a.completed(), Some(id));
    let mut buf = [0; 1];
    assert!(matches!(once(left.read(&mut buf)), Poll::Ready(Ok(0))));
    for _ in 0..2 {
        let ack = pair.a.output(&pair.env).await.unwrap().unwrap();
        let ack = acks_of(&pair, &ack);
        assert_eq!((ack.send_id, ack.seq, ack.ack), (77, 0, Some(0)));
        assert!(!ack.close && !ack.reset);
        assert!(pair.a.output(&pair.env).await.unwrap().is_none());
        // The peer did not hear the ACK and repeats its CLOSE.
        pair.a
            .input(&mut pair.env, peer, data.clone())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_second_close_after_ours_is_acknowledged_at_its_own_number() {
    let mut pair = Pair::new();
    let (mut left, mut right) = pair.connect().await;
    let a = *pair.a.flows.keys().next().unwrap();
    let b = *pair.b.flows.keys().next().unwrap();
    assert!(once(right.shutdown()).is_pending());
    assert!(forward(&mut pair.env, &mut pair.b, &mut pair.a).await);
    let mut buf = [0; 1];
    assert!(matches!(once(left.read(&mut buf)), Poll::Ready(Ok(0))));
    assert!(once(left.shutdown()).is_pending());
    let mut ours = None;
    while let Some(out) = pair.a.output(&pair.env).await.unwrap() {
        let packet = acks_of(&pair, &out);
        if packet.close {
            assert_eq!(packet.ack, Some(1));
            ours = Some(packet.seq);
        }
    }
    let second = Packet {
        send_id: a,
        receive_id: b,
        seq: 2,
        ack: ours,
        close: true,
        ..Packet::default()
    };
    let data = pair
        .b
        .local
        .encode(&second, pair.a.local.hash(), 8080, 3211, 2)
        .unwrap();
    let peer = pair.b.local.hash();
    let mut state = None;
    for _ in 0..2 {
        pair.a
            .input(&mut pair.env, peer, data.clone())
            .await
            .unwrap();
        let ack = pair.a.output(&pair.env).await.unwrap().unwrap();
        let ack = acks_of(&pair, &ack);
        assert_eq!((ack.seq, ack.ack, ack.close), (0, Some(2), false));
        assert!(pair.a.output(&pair.env).await.unwrap().is_none());
        let now = pair.a.flows[&a].rx.ack(true);
        assert_eq!(*state.get_or_insert(now.clone()), now);
    }
}

#[tokio::test]
async fn silent_peer_after_final_write_fails_the_stream_without_fabricating_eof() {
    let mut pair = Pair::new();
    let (mut left, _right) = pair.connect().await;
    left.write_all(b"+").await.unwrap();
    let last = pair.a.output(&pair.env).await.unwrap().unwrap();
    let mut buf = [0; 1];
    for _ in 0..10 {
        assert!(once(left.read(&mut buf)).is_pending());
        assert!(once(left.shutdown()).is_pending());
        assert_eq!(next_repair(&mut pair).await.unwrap().data, last.data);
    }
    assert!(next_repair(&mut pair).await.is_none());
    assert!(
        matches!(once(left.read(&mut buf)), Poll::Ready(Err(e)) if e.kind() == ErrorKind::TimedOut)
    );
    assert!(
        matches!(once(left.shutdown()), Poll::Ready(Err(e)) if e.kind() == ErrorKind::TimedOut)
    );
    assert!(pair.a.flows.is_empty());
}
