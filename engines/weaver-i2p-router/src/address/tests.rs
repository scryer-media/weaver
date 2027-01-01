// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{RouteKey, tcp::record::I2P};
use base64::Engine;
use data_encoding::BASE32_NOPAD;

fn channel() -> (
    watch::Sender<Capabilities>,
    RouterHandle,
    mpsc::Receiver<Open>,
) {
    let (send, caps) = watch::channel(Capabilities {
        generation: Generation(1),
        route: Some(RouteKey([1; 32])),
        ipv4: None,
        ipv6: None,
    });
    let (handle, rx) =
        RouterHandle::bind(Budget::new(64).unwrap(), caps, Generation(1), 1).unwrap();
    (send, handle, rx)
}

#[test]
fn names_are_local_and_cannot_override_hashes_or_complete_destinations() {
    let budget = Budget::new(64).unwrap();
    let mut names = names::Names::new(&budget).unwrap();
    let dest = &[0; 387];
    let hash = names::destination(dest).unwrap();
    let b32 = format!(
        "{}.b32.i2p",
        BASE32_NOPAD.encode(hash.as_bytes()).to_ascii_lowercase()
    );
    assert!(names.set(&b32, DestHash::new([1; 32])).is_err());
    assert_eq!(names.resolve(&b32), Ok(hash));
    let full = I2P.encode(dest);
    assert_eq!(names.resolve(&full), Ok(hash));
    assert_eq!(names.resolve(&format!("{full}.i2p")), Ok(hash));
    assert_eq!(names.resolve("tracker.i2p"), Err(names::Error::UnknownName));
    names.set("Tracker.I2P", hash).unwrap();
    assert_eq!(names.resolve("tracker.i2p"), Ok(hash));
    assert!(names.remove("Tracker.i2p").unwrap());
    for invalid in [
        "localhost",
        "https://test.i2p",
        "a..b.i2p",
        "x.b32.i2p",
        "bad\n.i2p",
        "",
        "127.0.0.1",
        "t.i2p:80",
    ] {
        assert_eq!(names.resolve(invalid), Err(names::Error::Invalid));
    }
    for n in 0..names::MAX_TABLE {
        names.set(&format!("a{n}.i2p"), hash).unwrap();
    }
    assert_eq!(names.set("extra.i2p", hash), Err(names::Error::Full));
    names.set("a0.i2p", DestHash::new([1; 32])).unwrap();
}

#[tokio::test]
async fn opening_counts_against_capacity_and_stale_result_never_becomes_live() {
    let (route, handle, mut requests) = channel();
    let open = handle.open_address(Options::default());
    let answer = async {
        let request = requests.recv().await.unwrap();
        assert!(matches!(
            handle.open_address(Options::default()).await,
            Err(Error::Busy)
        ));
        route.send_modify(|caps| caps.generation = Generation(2));
        let _ = request.reply.send(Ok(Bytes::from_static(&[0; 387])));
    };
    let (result, ()) = tokio::join!(open, answer);
    assert!(matches!(result, Err(Error::Closed)));
}

#[tokio::test]
async fn revocation_closes_listener_and_discards_already_accepted_stream() {
    let (route, handle, mut requests) = channel();
    let (address, mut endpoint) = tokio::join!(handle.open_address(Options::default()), async {
        let open = requests.recv().await.unwrap();
        open.reply.send(Ok(Bytes::from_static(&[0; 387]))).unwrap();
        open.endpoint
    });
    let address = address.unwrap();
    let (listener, incoming) = tokio::join!(address.listen(), async {
        let Command::Listen {
            incoming,
            handed,
            reply,
        } = endpoint.commands.recv().await.unwrap()
        else {
            panic!()
        };
        reply.send(Ok(Arc::new(Notify::new()))).unwrap();
        handed.hand();
        incoming
    });
    let mut listener = listener.unwrap();
    let (a, _b) = tokio::io::duplex(32);
    assert!(
        incoming
            .send((
                DestHash::new([2; 32]),
                Opened {
                    stream: Box::new(a),
                    read_mark: Default::default(),
                }
            ))
            .is_ok()
    );
    route.send_modify(|caps| caps.route = None);
    address.closed().await;
    assert!(matches!(listener.accept().await, Err(Error::Closed)));
    assert!(matches!(address.local(), Err(Error::Closed)));
}

// A listener that takes a stream from a pump waiting for room wakes it;
// one that takes from a pump with room left does not.
#[tokio::test]
async fn a_listener_wakes_the_pump_only_when_it_waits_for_room() {
    use futures::FutureExt;
    let (_route, handle, mut requests) = channel();
    let (address, mut endpoint) = tokio::join!(handle.open_address(Options::default()), async {
        let open = requests.recv().await.unwrap();
        open.reply.send(Ok(Bytes::from_static(&[0; 387]))).unwrap();
        open.endpoint
    });
    let address = address.unwrap();
    let ready = Arc::new(Notify::new());
    let (listener, (incoming, handed)) = tokio::join!(address.listen(), async {
        let Command::Listen {
            incoming,
            handed,
            reply,
        } = endpoint.commands.recv().await.unwrap()
        else {
            panic!()
        };
        reply.send(Ok(ready.clone())).unwrap();
        (incoming, handed)
    });
    let mut listener = listener.unwrap();
    let hand = |peer: u8| {
        handed.hand();
        let (stream, _) = tokio::io::duplex(8);
        let opened = Opened {
            stream: Box::new(stream),
            read_mark: Default::default(),
        };
        assert!(incoming.send((DestHash::new([peer; 32]), opened)).is_ok());
    };
    assert!(handed.may_hand(2));
    hand(1);
    assert_eq!(listener.accept().await.unwrap().0, DestHash::new([1; 32]));
    assert!(ready.notified().now_or_never().is_none());
    hand(2);
    hand(3);
    assert!(!handed.may_hand(2));
    assert_eq!(listener.accept().await.unwrap().0, DestHash::new([2; 32]));
    assert!(ready.notified().now_or_never().is_some());
    assert_eq!(handed.count(), 1);
    assert!(handed.may_hand(2));
}

// The pump takes a dial after its caller sends it, and answers it with its
// cause at its own deadline from then: the caller still receives that cause.
#[tokio::test(start_paused = true)]
async fn a_dial_answered_at_the_pump_deadline_keeps_its_cause() {
    let (_route, handle, mut requests) = channel();
    let (address, mut endpoint) = tokio::join!(handle.open_address(Options::default()), async {
        let open = requests.recv().await.unwrap();
        open.reply.send(Ok(Bytes::from_static(&[0; 387]))).unwrap();
        open.endpoint
    });
    let address = address.unwrap();
    let pump = async {
        let Command::Connect { reply, .. } = endpoint.commands.recv().await.unwrap() else {
            panic!()
        };
        tokio::time::sleep(DIAL_TIMEOUT + Duration::from_millis(1)).await;
        let _ = reply.send(Err(Error::Open(Unreached::Unanswered)));
    };
    let (result, ()) = tokio::join!(
        address.connect_first(
            DestHash::new([2; 32]),
            0,
            weaver_i2p_proto::session::Caller::SHARED,
            weaver_i2p_proto::session::FirstBytes::NONE
        ),
        pump
    );
    assert!(matches!(result, Err(Error::Open(Unreached::Unanswered))));
}
