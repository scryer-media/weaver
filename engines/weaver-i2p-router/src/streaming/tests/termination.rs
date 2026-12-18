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
