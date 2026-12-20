// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const RAW: DatagramKinds = DatagramKinds::NONE.with(DatagramKind::Raw);
const SIGNED: DatagramKinds = DatagramKinds::NONE.with(DatagramKind::Datagram1);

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
    let found = split(&mut data);
    assert_eq!(data, [stream.clone(), with_protocol(&stream, 99)]);
    let kinds: Vec<_> = found
        .iter()
        .map(|item| match item {
            Inbound::Raw(envelope) => {
                assert_eq!(
                    (envelope.from_port, envelope.to_port, &envelope.body[..]),
                    (6969, 7000, &b"reply"[..])
                );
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
            Some(DatagramLoss::Legacy),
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
    let envelope = |to_port| datagram::unwrap(&raw(to_port, b"reply")).unwrap();
    let used = budget.used(Class::Streams);
    for _ in 0..queue + 1 {
        ports.deliver(peer, envelope(7000), &budget, &mut outbox);
    }
    ports.deliver(peer, envelope(7001), &budget, &mut outbox);
    assert_eq!(budget.used(Class::Streams), used + queue * 5);
    let first = rx.try_recv().unwrap();
    assert_eq!(
        (first.peer, first.from_port, &first.payload[..]),
        (peer, 6969, &b"reply"[..])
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
    ports.deliver(peer, envelope(7000), &budget, &mut outbox);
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
    let envelope = || datagram::unwrap(&raw(7000, b"reply")).unwrap();
    for _ in 0..share + 1 {
        ports.deliver(peer, envelope(), &budget, &mut outbox);
    }
    assert_eq!(ports.unreported(DatagramLoss::Full), 1);
    // Reading one makes room for one.
    drop(rx.try_recv().unwrap());
    ports.deliver(peer, envelope(), &budget, &mut outbox);
    ports.deliver(peer, envelope(), &budget, &mut outbox);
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
    ports.deliver(
        peer,
        datagram::unwrap(&raw(7000, b"reply")).unwrap(),
        &budget,
        &mut outbox,
    );
    assert!(queries.try_recv().is_err());
    assert_eq!(ports.unreported(DatagramLoss::Unexpected), 1);
    assert_eq!(budget.used(Class::Streams), used);
    ports.deliver(
        peer,
        datagram::unwrap(&raw(7001, b"reply")).unwrap(),
        &budget,
        &mut outbox,
    );
    let got = replies.try_recv().unwrap();
    assert_eq!(
        (got.kind, &got.payload[..]),
        (DatagramKind::Raw, &b"reply"[..])
    );
}
