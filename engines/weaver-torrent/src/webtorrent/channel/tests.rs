// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
use super::*;
use std::{
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::{Wake, Waker},
    time::{Duration, Instant},
};
use weaver_webrtc::{
    connection::Setup,
    dtls::Identity,
    ice::SentOffer,
    sdp::{Allowed, Description},
};

#[derive(Default)]
struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
}

#[test]
fn consent_does_not_wake_a_pending_reader_but_data_and_stop_do() {
    let a = Allowed::check(([11, 0, 0, 1], 6881).into(), |_| true).unwrap();
    let b = Allowed::check(([11, 0, 0, 2], 6881).into(), |_| true).unwrap();
    let left = Identity::generate(1_800_000_000).unwrap();
    let right = Identity::generate(1_800_000_000).unwrap();
    let offer = Description::local([1; 24], left.fingerprint(), None, &[a]);
    let mut now = Instant::now();
    let (mut remote, answer) = Connection::answer(
        offer.clone(),
        &[b],
        Setup {
            identity: &right,
            now,
            entropy: [2; 32],
            budget: Default::default(),
        },
        |addr| addr == a.addr(),
    )
    .unwrap();
    let mut local = Connection::offered(
        SentOffer::new(offer),
        answer,
        Setup {
            identity: &left,
            now,
            entropy: [3; 32],
            budget: Default::default(),
        },
        |addr| addr == b.addr(),
    )
    .unwrap();
    let mut buf = Vec::new();
    loop {
        let mut sent = false;
        for reverse in [false, true] {
            let (src, dst, from) = if reverse {
                (&mut remote, &mut local, b)
            } else {
                (&mut local, &mut remote, a)
            };
            if src
                .check(&mut buf, now)
                .or_else(|| src.transmit(&mut buf, now))
                .is_some()
            {
                dst.receive(&mut buf, from, now);
                sent = true;
            }
        }
        if !sent {
            if local.state() == State::Open && remote.state() == State::Open {
                break;
            }
            now = local
                .deadline()
                .into_iter()
                .chain(remote.deadline())
                .min()
                .unwrap();
            local.timeout(now);
            remote.timeout(now);
        }
    }
    local.admitted();
    remote.admitted();
    let channel = Channel::new(local, Default::default());
    let mut reader = Reader(channel.clone(), Bytes::new());
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    let mut writer = Writer(channel.clone());
    assert!(matches!(
        Pin::new(&mut writer).poll_write(&mut cx, b"sent"),
        Poll::Ready(Ok(4))
    ));
    let mut storage = [0; 32];
    let mut read = ReadBuf::new(&mut storage);
    assert!(
        Pin::new(&mut reader)
            .poll_read(&mut cx, &mut read)
            .is_pending()
    );
    now += Duration::from_secs(7);
    assert_eq!(remote.transmit(&mut buf, now), Some(a));
    assert_eq!(&buf[..2], &[0, 1]);
    channel.core.lock().receive(&mut buf, b, now);
    channel.wake();
    assert_eq!(count.0.load(Relaxed), 0);
    assert!(remote.write(Bytes::from_static(b"payload")).is_none());
    while remote.transmit(&mut buf, now).is_some() {
        channel.core.lock().receive(&mut buf, b, now);
        channel.wake();
    }
    assert_eq!(count.0.load(Relaxed), 1);
    assert!(matches!(
        Pin::new(&mut reader).poll_read(&mut cx, &mut read),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(read.filled(), b"payload");
    assert!(
        Pin::new(&mut reader)
            .poll_read(&mut cx, &mut read)
            .is_pending()
    );
    // An unacknowledged writer eventually parks on the bounded send grant.
    let block = [1; 16384];
    while let Poll::Ready(result) = Pin::new(&mut writer).poll_write(&mut cx, &block) {
        assert!(result.unwrap() > 0);
    }
    channel.wake();
    assert_eq!(count.0.load(Relaxed), 1, "full writer stayed parked");
    while channel.core.lock().write_room() == 0 {
        assert_eq!(channel.core.lock().transmit(&mut buf, now), Some(b));
        remote.receive(&mut buf, a, now);
        channel.wake();
    }
    assert_eq!(count.0.load(Relaxed), 2, "writer woke when room returned");
    while let Poll::Ready(result) = Pin::new(&mut writer).poll_write(&mut cx, &block) {
        assert!(result.unwrap() > 0);
    }
    channel.shutdown.cancel();
    channel.wake();
    assert_eq!(count.0.load(Relaxed), 4);
    assert!(matches!(
        Pin::new(&mut writer).poll_write(&mut cx, &block),
        Poll::Ready(Err(_))
    ));
}
