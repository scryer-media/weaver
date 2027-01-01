// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_proto::streaming::Local;

impl Outgoing {
    pub(in super::super) fn new(
        peer: DestHash,
        (from_port, to_port): (u16, u16),
        sender: Sender,
        payload: &[u8],
        charge: Charge,
    ) -> Self {
        Self {
            peer,
            from_port,
            to_port,
            sender,
            payload: Bytes::copy_from_slice(payload),
            _charge: charge,
        }
    }
}

impl Ports {
    pub(in super::super) fn bound(&self) -> usize {
        self.bound.len()
    }

    pub(in super::super) fn unreported(&self, loss: DatagramLoss) -> u32 {
        self.lost[loss.id()]
    }
}

const RAW: DatagramKinds = DatagramKinds::NONE.with(DatagramKind::Raw);
const SIGNED: DatagramKinds = DatagramKinds::NONE.with(DatagramKind::Datagram1);

fn local(seed: u8) -> Local {
    let key = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let mut destination = vec![0; 391];
    destination[352..384].copy_from_slice(aws_lc_rs::signature::KeyPair::public_key(&key).as_ref());
    destination[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    Local::new(destination.into(), &[seed; 32]).unwrap()
}

// A Datagram1 from `local`'s destination to `to_port`.
fn signed(local: &Local, to_port: u16, payload: &[u8]) -> Bytes {
    let body = Datagram1::encode(local, payload).unwrap();
    datagram::wrap(Kind::Datagram1, 6881, to_port, &body).unwrap()
}

fn opened(data: &Bytes, carrier: DestHash) -> Opened {
    opened_from(data, Origin::Known(carrier))
}

fn opened_from(data: &Bytes, carrier: Origin) -> Opened {
    match split(carrier, &mut vec![data.clone()]).pop() {
        Some(Inbound::Datagram(opened)) => opened,
        Some(Inbound::Lost(loss)) => panic!("{loss:?}"),
        None => panic!("not a datagram"),
    }
}

fn raw(to_port: u16, payload: &[u8]) -> Bytes {
    datagram::wrap(Kind::Raw, 6969, to_port, payload).unwrap()
}

fn with_protocol(data: &Bytes, protocol: u8) -> Bytes {
    let mut data = data.to_vec();
    data[13] = protocol;
    data.into()
}

fn events(outbox: &mut Outbox) -> Vec<Event> {
    outbox
        .take()
        .into_iter()
        .map(|event| match event {
            RouterEvent::Datagram(event) => event,
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn split_takes_datagram_cloves_and_leaves_the_rest_in_order() {
    let raw = raw(7000, b"reply");
    let stream = with_protocol(&raw, 6);
    let mut broken = raw.to_vec();
    let last = broken.len() - 5;
    broken[last] ^= 1;
    let mut data = vec![
        stream.clone(),
        raw.clone(),
        datagram::wrap(Kind::Datagram2, 1, 2, b"x").unwrap(),
        datagram::wrap(Kind::Datagram3, 1, 2, b"x").unwrap(),
        with_protocol(&raw, 17),
        broken.into(),
        with_protocol(&stream, 99),
    ];
    let found = split(Origin::Known(DestHash::new([5; 32])), &mut data);
    assert_eq!(data, [stream.clone(), with_protocol(&stream, 99)]);
    let kinds: Vec<_> = found
        .iter()
        .map(|item| match item {
            Inbound::Datagram(opened) => {
                assert_eq!(
                    (opened.kind, opened.from_port, opened.to_port),
                    (Kind::Raw, 6969, 7000)
                );
                assert_eq!((&opened.body[..], opened.payload_at), (&b"reply"[..], 0));
                None
            }
            Inbound::Lost(loss) => Some(*loss),
        })
        .collect();
    assert_eq!(
        kinds,
        [
            None,
            Some(DatagramLoss::Unexpected),
            Some(DatagramLoss::Unexpected),
            Some(DatagramLoss::Malformed),
            Some(DatagramLoss::Malformed),
        ]
    );
}

#[test]
fn a_port_binds_once_within_the_cap_and_frees_when_dropped() {
    let mut outbox = Outbox::default();
    let mut ports = Ports::default();
    let mut receivers = Vec::new();
    for port in 1..=PORTS as u16 {
        let (tx, rx) = mpsc::channel(1);
        ports.bind(port, RAW, tx, &mut outbox).unwrap();
        receivers.push(rx);
    }
    let (tx, _rx) = mpsc::channel(1);
    assert_eq!(
        ports.bind(1, RAW, tx.clone(), &mut outbox),
        Err(Error::Listener(ListenerCause::PortTaken))
    );
    assert_eq!(
        ports.bind(99, RAW, tx.clone(), &mut outbox),
        Err(Error::Busy)
    );
    assert_eq!(events(&mut outbox), [Event::Bound; PORTS]);
    drop(receivers.remove(0));
    assert!(!ports.sends_from(1, &mut outbox));
    assert_eq!(events(&mut outbox), [Event::Unbound]);
    ports.bind(1, RAW, tx, &mut outbox).unwrap();
    assert_eq!(ports.bound(), PORTS);
}

#[test]
fn a_raw_datagram_reaches_only_its_port_within_the_queue_and_budget() {
    let budget = Budget::new(64).unwrap();
    let mut outbox = Outbox::default();
    let mut ports = Ports::default();
    let queue = budget.datagrams_per_address();
    let (tx, mut rx) = mpsc::channel(queue);
    ports.bind(7000, RAW, tx, &mut outbox).unwrap();
    outbox.take();
    let peer = DestHash::new([5; 32]);
    let envelope = |to_port| {
        Opened::raw(
            datagram::unwrap(&raw(to_port, b"reply")).unwrap(),
            Origin::Known(peer),
        )
    };
    let used = budget.used(Class::Streams);
    for _ in 0..queue + 1 {
        ports.deliver(envelope(7000), &budget, &mut outbox);
    }
    ports.deliver(envelope(7001), &budget, &mut outbox);
    assert_eq!(budget.used(Class::Streams), used + queue * 5);
    let first = rx.try_recv().unwrap();
    assert_eq!(
        (first.peer, first.from_port, &first.payload[..]),
        (Origin::Known(peer), 6969, &b"reply"[..])
    );
    let start = Instant::now();
    ports.report(start, &mut outbox);
    assert_eq!(
        events(&mut outbox),
        [
            Event::Moved {
                sent: 0,
                received: queue as u32
            },
            Event::Dropped {
                loss: DatagramLoss::Unbound,
                count: 1
            },
            Event::Dropped {
                loss: DatagramLoss::Full,
                count: 1
            },
        ]
    );
    drop(first);
    while rx.try_recv().is_ok() {}
    assert_eq!(budget.used(Class::Streams), used);
    // A closed port is unbound when a datagram next comes for it.
    drop(rx);
    ports.deliver(envelope(7000), &budget, &mut outbox);
    assert_eq!(events(&mut outbox), [Event::Unbound]);
    assert_eq!(ports.bound(), 0);
}

#[test]
fn a_port_holds_unread_datagrams_up_to_the_address_share_at_each_delivery() {
    let budget = Budget::new(64).unwrap();
    let mut outbox = Outbox::default();
    let mut ports = Ports::default();
    let (tx, mut rx) = mpsc::channel(budget.datagrams_per_address());
    ports.bind(7000, RAW, tx, &mut outbox).unwrap();
    // A second address halves the share the port was bound with.
    let _first = budget.address();
    let _second = budget.address();
    let share = budget.datagrams_per_address();
    let peer = DestHash::new([5; 32]);
    let envelope = || {
        Opened::raw(
            datagram::unwrap(&raw(7000, b"reply")).unwrap(),
            Origin::Known(peer),
        )
    };
    for _ in 0..share + 1 {
        ports.deliver(envelope(), &budget, &mut outbox);
    }
    assert_eq!(ports.unreported(DatagramLoss::Full), 1);
    // Reading one makes room for one.
    drop(rx.try_recv().unwrap());
    ports.deliver(envelope(), &budget, &mut outbox);
    ports.deliver(envelope(), &budget, &mut outbox);
    assert_eq!(ports.unreported(DatagramLoss::Full), 2);
}

#[test]
fn counts_are_reported_once_per_interval_and_only_when_they_moved() {
    let mut outbox = Outbox::default();
    let mut ports = Ports::default();
    let start = Instant::now();
    ports.report(start, &mut outbox);
    assert!(outbox.take().is_empty());
    ports.sent();
    ports.report(start, &mut outbox);
    assert_eq!(
        events(&mut outbox),
        [Event::Moved {
            sent: 1,
            received: 0
        }]
    );
    ports.sent();
    ports.lost(DatagramLoss::Busy);
    ports.report(start + EVERY - Duration::from_millis(1), &mut outbox);
    assert!(outbox.take().is_empty());
    ports.report(start + EVERY, &mut outbox);
    assert_eq!(
        events(&mut outbox),
        [
            Event::Moved {
                sent: 1,
                received: 0
            },
            Event::Dropped {
                loss: DatagramLoss::Busy,
                count: 1
            },
        ]
    );
    ports.report(start + EVERY * 3, &mut outbox);
    assert!(outbox.take().is_empty());
}

#[test]
fn a_port_receives_only_the_kinds_it_was_bound_for() {
    let budget = Budget::new(64).unwrap();
    let mut outbox = Outbox::default();
    let mut ports = Ports::default();
    let (tx, mut queries) = mpsc::channel(budget.datagrams_per_address());
    ports.bind(7000, SIGNED, tx, &mut outbox).unwrap();
    let (tx, mut replies) = mpsc::channel(budget.datagrams_per_address());
    ports.bind(7001, RAW, tx, &mut outbox).unwrap();
    let peer = DestHash::new([5; 32]);
    let used = budget.used(Class::Streams);
    ports.deliver(opened(&raw(7000, b"reply"), peer), &budget, &mut outbox);
    assert!(queries.try_recv().is_err());
    assert_eq!(ports.unreported(DatagramLoss::Unexpected), 1);
    assert_eq!(budget.used(Class::Streams), used);
    ports.deliver(opened(&raw(7001, b"reply"), peer), &budget, &mut outbox);
    let got = replies.try_recv().unwrap();
    assert_eq!(
        (got.kind, &got.payload[..]),
        (DatagramKind::Raw, &b"reply"[..])
    );
    // A Datagram1 reaches the query port, not the raw one.
    let sender = local(6);
    let query = opened(&signed(&sender, 7001, b"ping"), sender.hash());
    ports.deliver(query, &budget, &mut outbox);
    assert!(replies.try_recv().is_err());
    assert_eq!(ports.unreported(DatagramLoss::Unexpected), 2);
    let query = opened(&signed(&sender, 7000, b"ping"), sender.hash());
    ports.deliver(query, &budget, &mut outbox);
    let got = queries.try_recv().unwrap();
    assert_eq!(
        (got.kind, got.peer, got.from_port, &got.payload[..]),
        (
            DatagramKind::Datagram1,
            Origin::Known(sender.hash()),
            6881,
            &b"ping"[..]
        )
    );
}

// A Datagram1 is opened on the worker against the destination whose
// session carried it: its signer is that destination, verified, and every
// failed check is dropped with its cause.
#[test]
fn split_verifies_a_datagram1_against_its_carrier() {
    let sender = local(6);
    let good = signed(&sender, 7000, b"find_node");
    let opened = opened(&good, sender.hash());
    assert_eq!(
        (opened.kind, opened.from_port, opened.to_port),
        (Kind::Datagram1, 6881, 7000)
    );
    assert_eq!(&opened.body[opened.payload_at..], b"find_node");
    assert_eq!(opened.body.len(), 391 + 64 + 9);

    let body = |data: &Bytes| datagram::unwrap(data).unwrap().body;
    let rewrap = |body: &[u8]| datagram::wrap(Kind::Datagram1, 6881, 7000, body).unwrap();
    let mut tampered = body(&good);
    *tampered.last_mut().unwrap() ^= 1;
    let mut other_type = body(&good);
    other_type[387..389].copy_from_slice(&1u16.to_be_bytes());
    let mut certificate = body(&good);
    certificate[384] = 3;
    let mut broken = good.to_vec();
    let last = broken.len() - 5;
    broken[last] ^= 1;
    let cases = [
        (rewrap(&tampered), DatagramLoss::Forged),
        (rewrap(&other_type), DatagramLoss::Signer),
        // Signed by another destination than the one that carried it.
        (signed(&local(7), 7000, b"find_node"), DatagramLoss::Relayed),
        (rewrap(&body(&good)[..426]), DatagramLoss::Malformed),
        (rewrap(&certificate), DatagramLoss::Malformed),
        (broken.into(), DatagramLoss::Malformed),
    ];
    for (data, expected) in cases {
        let found = split(Origin::Known(sender.hash()), &mut vec![data]);
        assert!(
            matches!(found[..], [Inbound::Lost(loss)] if loss == expected),
            "{expected:?}"
        );
    }
}

// Garlic that named no sender: a raw datagram reaches its port with no
// sender, and a Datagram1 is verified against the destination it carries
// and named by it, so a forged one is still refused.
#[test]
fn a_datagram_from_garlic_that_named_no_sender() {
    let budget = Budget::new(64).unwrap();
    let mut outbox = Outbox::default();
    let mut ports = Ports::default();
    let (tx, mut queries) = mpsc::channel(budget.datagrams_per_address());
    ports.bind(7000, SIGNED, tx, &mut outbox).unwrap();
    let (tx, mut replies) = mpsc::channel(budget.datagrams_per_address());
    ports.bind(7001, RAW, tx, &mut outbox).unwrap();
    ports.deliver(
        opened_from(&raw(7001, b"reply"), Origin::Unnamed),
        &budget,
        &mut outbox,
    );
    let got = replies.try_recv().unwrap();
    assert_eq!(
        (got.kind, got.peer, &got.payload[..]),
        (DatagramKind::Raw, Origin::Unnamed, &b"reply"[..])
    );
    let sender = local(6);
    ports.deliver(
        opened_from(&signed(&sender, 7000, b"ping"), Origin::Unnamed),
        &budget,
        &mut outbox,
    );
    let got = queries.try_recv().unwrap();
    assert_eq!(got.peer, Origin::Known(sender.hash()));
    let mut tampered = datagram::unwrap(&signed(&sender, 7000, b"ping"))
        .unwrap()
        .body;
    *tampered.last_mut().unwrap() ^= 1;
    let forged = datagram::wrap(Kind::Datagram1, 6881, 7000, &tampered).unwrap();
    assert!(matches!(
        split(Origin::Unnamed, &mut vec![forged])[..],
        [Inbound::Lost(DatagramLoss::Forged)]
    ));
}

// What a port holds of a Datagram1 is the body it came in, charged whole
// until it is read: the payload is a view of it, not a copy.
#[test]
fn a_datagram1_waiting_is_charged_whole_and_given_back() {
    let budget = Budget::new(64).unwrap();
    let mut outbox = Outbox::default();
    let mut ports = Ports::default();
    let (tx, mut rx) = mpsc::channel(budget.datagrams_per_address());
    ports.bind(7000, SIGNED, tx, &mut outbox).unwrap();
    let sender = local(6);
    let used = budget.used(Class::Streams);
    ports.deliver(
        opened(&signed(&sender, 7000, b"announce_peer"), sender.hash()),
        &budget,
        &mut outbox,
    );
    assert_eq!(budget.used(Class::Streams), used + 391 + 64 + 13);
    let got = rx.try_recv().unwrap();
    assert_eq!(&got.payload[..], b"announce_peer");
    drop(got);
    assert_eq!(budget.used(Class::Streams), used);
}

// The torrent engine selects over two ports' `recv`: a losing branch is
// dropped at whichever await it reached and must take nothing with it.
#[tokio::test]
async fn a_dropped_recv_takes_nothing_and_the_next_one_gets_the_datagram() {
    use futures::FutureExt;
    let (_route, caps) = tokio::sync::watch::channel(crate::Capabilities {
        generation: crate::Generation(1),
        route: Some(crate::RouteKey([1; 32])),
        ipv4: None,
        ipv6: None,
    });
    let budget = Budget::new(64).unwrap();
    let (handle, mut requests) =
        super::super::RouterHandle::bind(budget.clone(), caps, crate::Generation(1), 1).unwrap();
    let (address, mut endpoint) = tokio::join!(
        handle.open_address(super::super::Options::default()),
        async {
            let open = requests.recv().await.unwrap();
            open.reply.send(Ok(Bytes::from_static(&[0; 387]))).unwrap();
            open.endpoint
        }
    );
    let address = address.unwrap();
    let (port, incoming) = tokio::join!(address.bind_datagrams(7, RAW), async {
        let Some(Command::BindDatagrams {
            incoming, reply, ..
        }) = endpoint.commands.recv().await
        else {
            panic!("expected a bind")
        };
        reply.send(Ok(())).unwrap();
        incoming
    });
    let port = port.unwrap();
    // One read waits on the channel holding the lock, a second waits on
    // the lock behind it.
    let mut first = Box::pin(port.recv());
    let mut second = Box::pin(port.recv());
    assert!(first.as_mut().now_or_never().is_none());
    assert!(second.as_mut().now_or_never().is_none());
    let charge = budget.charge(Class::Streams, 5).unwrap();
    assert!(
        incoming
            .try_send(Received {
                kind: DatagramKind::Raw,
                peer: Origin::Known(DestHash::new([2; 32])),
                from_port: 9,
                payload: Bytes::from_static(b"hello"),
                _charge: charge,
            })
            .is_ok()
    );
    // Both are dropped before either is polled again.
    drop(first);
    drop(second);
    let got = port.recv().await.unwrap();
    assert_eq!((got.kind, got.from_port), (DatagramKind::Raw, 9));
    assert_eq!(got.peer, Origin::Known(DestHash::new([2; 32])));
    assert_eq!(got.payload.as_ref(), b"hello");
    // A read waiting as the address closes says Down, and so does the next.
    let mut waiting = Box::pin(port.recv());
    assert!(waiting.as_mut().now_or_never().is_none());
    address.close();
    assert!(matches!(waiting.await, Err(Error::Down)));
    assert!(matches!(port.recv().await, Err(Error::Down)));
    assert!(matches!(
        port.send(DestHash::new([2; 32]), 9, Sender::Raw, b"x"),
        Err(Error::Closed)
    ));
}
