// SPDX-License-Identifier: GPL-3.0-or-later
use super::*;

const PAYLOAD: &[u8] = b"binary channel through the encrypted datagram path";

fn addr(host: u8, port: u16) -> Allowed {
    Allowed::check(SocketAddr::from(([11, 0, 0, host], port)), |_| true).unwrap()
}

fn setup(identity: &Identity, budget: Arc<Budget>, now: Instant, seed: u8) -> Setup<'_> {
    Setup {
        identity,
        budget,
        now,
        entropy: [seed; 32],
    }
}

struct Network {
    a: Connection,
    b: Connection,
    from_a: Allowed,
    from_b: Allowed,
    offer: Description,
    answer: Description,
    now: Instant,
}

impl Network {
    fn new(passive: bool) -> Self {
        Self::with_addresses(passive, addr(1, 1000), addr(2, 2000))
    }

    fn with_addresses(passive: bool, from_a: Allowed, from_b: Allowed) -> Self {
        Self::with_pool(
            passive,
            from_a,
            from_b,
            Arc::new(Budget::default()),
            Instant::now(),
        )
    }

    fn with_pool(
        passive: bool,
        from_a: Allowed,
        from_b: Allowed,
        pool: Arc<Budget>,
        now: Instant,
    ) -> Self {
        let left = Identity::generate(1_800_000_000).unwrap();
        let right = Identity::generate(1_800_000_000).unwrap();
        let mut offer = Description::local([1; 24], left.fingerprint(), None, &[from_a]);
        if passive {
            offer.setup = sdp::Setup::Active;
        }
        let (b, answer) = Connection::answer(
            Description::parse(&offer.encode(), false).unwrap(),
            &[from_b],
            setup(&right, pool.clone(), now, 2),
            |_| true,
        )
        .unwrap();
        let a = Connection::offered(
            SentOffer::new(offer.clone()),
            Description::parse(&answer.encode(), true).unwrap(),
            setup(&left, pool, now, 3),
            |_| true,
        )
        .unwrap();
        Self {
            a,
            b,
            from_a,
            from_b,
            offer,
            answer,
            now,
        }
    }

    fn packet(sender: &mut Connection, to: Allowed, now: Instant) -> Option<Vec<u8>> {
        let mut packet = Vec::new();
        let address = sender
            .check(&mut packet, now)
            .or_else(|| sender.transmit(&mut packet, now))?;
        assert_eq!(address, to);
        assert!(!packet.windows(PAYLOAD.len()).any(|s| s == PAYLOAD));
        Some(packet)
    }

    fn send(
        sender: &mut Connection,
        receiver: &mut Connection,
        from: Allowed,
        to: Allowed,
        now: Instant,
    ) -> bool {
        let Some(mut packet) = Self::packet(sender, to, now) else {
            return false;
        };
        receiver.receive(&mut packet, from, now);
        true
    }

    // Only simulated protocol deadlines advance this clock.
    fn advance(&mut self) {
        self.now = [self.a.deadline(), self.b.deadline()]
            .into_iter()
            .flatten()
            .min()
            .unwrap();
        self.a.timeout(self.now);
        self.b.timeout(self.now);
    }

    fn step(&mut self) {
        let sent = Self::send(&mut self.a, &mut self.b, self.from_a, self.from_b, self.now);
        if !Self::send(&mut self.b, &mut self.a, self.from_b, self.from_a, self.now) && !sent {
            self.advance();
        }
    }

    fn open(&mut self) {
        while self.a.state() != State::Open || self.b.state() != State::Open {
            assert!(
                !matches!(self.a.state(), State::Closed(_)),
                "{:?}",
                self.a.state()
            );
            assert!(
                !matches!(self.b.state(), State::Closed(_)),
                "{:?}",
                self.b.state()
            );
            self.step();
        }
        assert_eq!(self.a.remote(), Some(self.from_b.addr()));
        assert_eq!(self.b.remote(), Some(self.from_a.addr()));
        self.a.admitted();
        self.b.admitted();
    }

    // Other peers hold the part of the pool first windows come from, so
    // both sides open with the minimum. It is free again afterwards.
    fn open_at_minimum(&mut self) {
        let Peer::Live(a) = &self.a.0 else { panic!() };
        let held = a
            .budget
            .reserve(Class::Receive, Class::Receive.maximum() / 4)
            .unwrap();
        self.open();
        for peer in [&self.a, &self.b] {
            let Peer::Live(peer) = &peer.0 else { panic!() };
            assert_eq!(peer.grants.receive.amount(), MIN_GRANT);
        }
        drop(held);
    }
}

#[test]
fn the_first_packet_states_the_receive_window_both_sides_reserved() {
    // Both DTLS roles, so each side sends an INIT and answers one.
    for passive in [false, true] {
        let mut net = Network::new(passive);
        net.open();
        for (from, to) in [(&net.a, &net.b), (&net.b, &net.a)] {
            let (Peer::Live(from), Peer::Live(to)) = (&from.0, &to.0) else {
                panic!()
            };
            assert_eq!(from.grants.receive.amount(), MAX_RECEIVE);
            assert_eq!(to.association.first_peer_window(), MAX_RECEIVE / 2);
        }
    }
}

#[test]
fn first_windows_leave_the_pool_for_setups_and_windows_in_use() {
    let pool = Arc::new(Budget::default());
    let maximum = Class::Receive.maximum();
    let now = Instant::now();
    let mut live = Vec::new();
    let mut smallest = MAX_RECEIVE;
    for i in 0..32 {
        let port = 1000 + 2 * i;
        let mut net =
            Network::with_pool(false, addr(1, port), addr(2, port + 1), pool.clone(), now);
        net.open();
        for (from, to) in [(&net.a, &net.b), (&net.b, &net.a)] {
            let (Peer::Live(from), Peer::Live(to)) = (&from.0, &to.0) else {
                panic!()
            };
            let grant = from.grants.receive.amount();
            assert!(grant <= smallest, "first windows only shrink as they fill");
            smallest = grant;
            // What the peer was told is what this side holds.
            assert_eq!(to.association.first_peer_window(), grant / 2);
        }
        live.push(net);
    }
    assert_eq!(smallest, MIN_GRANT);
    // Idle peers above the minimum hold no more than a quarter.
    let extra: usize = live
        .iter()
        .flat_map(|net| [&net.a, &net.b])
        .map(|peer| {
            let Peer::Live(peer) = &peer.0 else { panic!() };
            peer.grants.receive.amount() - MIN_GRANT
        })
        .sum();
    assert!(extra > 0 && extra <= maximum / 4, "{extra}");
    let setups: Vec<_> = (0..256).map(|_| Grants::new(&pool)).collect();
    assert!(setups.iter().all(Result::is_ok));
}

#[test]
fn setup_crypto_work_for_both_dtls_roles() {
    use crate::budget::work;

    for passive in [false, true] {
        work::take();
        const PAIRS: usize = 32;
        for _ in 0..PAIRS {
            let mut net = Network::new(passive);
            net.open();
        }
        // Both peers authenticate a connectivity check, and the controlled
        // side authenticates one additional nomination. Every check succeeds.
        let sample = work::take();
        eprintln!("{PAIRS} pairs, passive={passive}, {sample:?}");
        // One setup key and two short-term integrity keys per endpoint.
        // Both roles take one EMS snapshot and two Finished snapshots.
        // The server also verifies the client's CertificateVerify.
        assert_eq!(
            (
                sample.setup_key.calls,
                sample.integrity_key.calls,
                sample.transcript.calls
            ),
            (2 * PAIRS, 4 * PAIRS, 7 * PAIRS)
        );
        assert_eq!(sample.request.calls, 3 * PAIRS);
        assert_eq!(sample.reply.calls, sample.request.calls);
        assert_eq!(sample.agree.calls, 2 * PAIRS);
        assert_eq!(sample.sign.calls, 2 * PAIRS);
        assert_eq!(sample.verify.calls, 2 * PAIRS);
    }
}

#[test]
fn consent_and_channel_data_share_the_selected_transmit_path() {
    let mut net = Network::new(false);
    net.open();
    while Network::send(&mut net.a, &mut net.b, net.from_a, net.from_b, net.now)
        || Network::send(&mut net.b, &mut net.a, net.from_b, net.from_a, net.now)
    {}
    // Both the signed refresh and encrypted data use the same unmarked
    // datagram interface. No traffic-class override crosses this boundary.
    let at = net.now + Duration::from_secs(6);
    let mut packet = Vec::new();
    assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
    assert_eq!(net.a.transmit(&mut packet, at), Some(net.from_b));
    let refresh = crate::stun::authenticate(&packet, &net.answer.password).unwrap();
    assert_eq!(refresh.kind, 1);
    assert!(!refresh.nominate);
    net.b.receive(&mut packet, net.from_a, at);
    assert_eq!(net.a.transmit(&mut packet, at), Some(net.from_b));
    assert_eq!(packet[0], 23);
    net.b.receive(&mut packet, net.from_a, at);
    assert_eq!(net.b.read().as_deref(), Some(PAYLOAD));
}

#[test]
fn idle_channel_wakes_only_for_consent() {
    let mut net = Network::new(false);
    net.open();
    // Finish opening control traffic and delayed acknowledgements.
    let settled = net.now + Duration::from_secs(10);
    while net.now < settled {
        net.step();
    }
    let end = net.now + Duration::from_secs(300);
    let mut wakes = [0, 0];
    let mut last: [Option<Instant>; 2] = [None, None];
    loop {
        let deadlines = [net.a.deadline().unwrap(), net.b.deadline().unwrap()];
        assert!(deadlines.iter().all(|&at| at >= net.now));
        if deadlines[0].min(deadlines[1]) >= end {
            break;
        }
        net.advance();
        for side in 0..2 {
            if deadlines[side] != net.now {
                continue;
            }
            let (sender, receiver, from, to) = if side == 0 {
                (&mut net.a, &mut net.b, net.from_a, net.from_b)
            } else {
                (&mut net.b, &mut net.a, net.from_b, net.from_a)
            };
            if let Some(previous) = last[side] {
                assert!((4000..=6000).contains(&(net.now - previous).as_millis()));
            }
            last[side] = Some(net.now);
            wakes[side] += 1;
            let mut request = Network::packet(sender, to, net.now).unwrap();
            assert_eq!(&request[..2], &[0, 1]);
            receiver.receive(&mut request, from, net.now);
            let mut reply = Network::packet(receiver, from, net.now).unwrap();
            assert_eq!(&reply[..2], &[1, 1]);
            sender.receive(&mut reply, to, net.now);
        }
        for (sender, to) in [(&mut net.a, net.from_b), (&mut net.b, net.from_a)] {
            assert_eq!(sender.state(), State::Open);
            assert!(Network::packet(sender, to, net.now).is_none());
        }
    }
    eprintln!("protocol deadlines per endpoint in 300 simulated seconds {wakes:?}");
    assert!(wakes.iter().all(|n| (50..=75).contains(n)));
}

#[test]
fn ipv6_candidates_keep_consent_and_carry_encrypted_data() {
    let v6 = |host, port| {
        let address = SocketAddr::from(([0x2001, 0x200, 1, 2, 3, 4, 5, host], port));
        Allowed::check(address, |addr| addr.is_ipv6()).unwrap()
    };
    let mut net = Network::with_addresses(false, v6(1, 1000), v6(2, 2000));
    net.open();
    // Drive the consent transactions past the original pair's expiry.
    let original_expiry = net.now + Duration::from_secs(30);
    while net.now <= original_expiry {
        net.step();
        assert_eq!(net.a.remote(), Some(net.from_b.addr()));
        assert_eq!(net.b.remote(), Some(net.from_a.addr()));
    }
    assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
    let received = loop {
        net.step();
        assert_eq!(net.a.state(), State::Open);
        assert_eq!(net.b.state(), State::Open);
        if let Some(data) = net.b.read() {
            break data;
        }
    };
    assert_eq!(received.as_ref(), PAYLOAD);
    assert_eq!(net.a.counters().address_changes, 0);
    assert_eq!(net.b.counters().address_changes, 0);
}

#[test]
fn platform_grants_cover_live_peers_and_concurrent_setups() {
    let pool = Arc::new(Budget::default());
    let expected = if cfg!(target_os = "android") { 48 } else { 64 } << 20;
    let live: Vec<_> = (0..500)
        .map(|_| {
            let mut grants = Grants::new(&pool).unwrap();
            grants.handshake.take();
            grants
        })
        .collect();
    let setups: Vec<_> = (0..256).map(|_| Grants::new(&pool).unwrap()).collect();
    assert!(pool.reserve(Class::Handshake, 1).is_none());
    for class in [Class::Send, Class::Receive] {
        let spare = expected - (live.len() + setups.len()) * MIN_GRANT;
        let _rest = pool.reserve(class, spare).unwrap();
        assert!(pool.reserve(class, 1).is_none());
    }
}

#[test]
#[ignore = "explicit, 500 live endpoints and one complete turnover in each layout"]
fn five_hundred_encrypted_endpoints_share_one_budget_through_churn() {
    const PAIRS: usize = 250;
    let ceiling = Class::Receive.maximum();
    for count in [1, 8] {
        let pool = Arc::new(Budget::default());
        let live_budget = ceiling - Grants::headroom(&pool);
        let sessions: Vec<_> = (0..count).map(|_| pool.session()).collect();
        let mut now = Instant::now();
        let mut open = |i: usize| {
            let port = 1000 + 2 * i as u16;
            let mut pair = Network::with_pool(
                false,
                addr(1, port),
                addr(2, port + 1),
                sessions[i % count].clone(),
                now,
            );
            pair.open_at_minimum();
            now = pair.now;
            // Distribute all complete grant pairs, preserving each pair's
            // size through turnover on both mobile and desktop.
            let units = live_budget / (2 * MIN_GRANT);
            let size = (units / PAIRS + usize::from(i % PAIRS < units % PAIRS)) * MIN_GRANT;
            for peer in [&mut pair.a, &mut pair.b] {
                assert_eq!(peer.grant(size, size), (size, size));
            }
            pair
        };
        let full = || {
            let setups: Vec<_> = (0..256).map(|_| Grants::new(&pool).unwrap()).collect();
            assert!(pool.reserve(Class::Receive, 1).is_none());
            assert!(pool.reserve(Class::Send, 1).is_none());
            assert!(pool.reserve(Class::Handshake, 1).is_none());
            drop(setups);
            assert!(pool.reserve(Class::Handshake, 16 << 20).is_some());
        };
        let mut live: VecDeque<_> = (0..PAIRS).map(&mut open).collect();
        full();
        let fill = |pair: &mut Network| {
            let Peer::Live(a) = &pair.a.0 else { panic!() };
            let window = a.grants.receive.amount() / 2;
            for start in (0..window).step_by(MIN_GRANT) {
                for peer in [&mut pair.a, &mut pair.b] {
                    let bytes = vec![0x37; (window - start).min(MIN_GRANT)];
                    assert!(peer.write(Bytes::from(bytes)).is_none());
                }
                while Network::send(&mut pair.a, &mut pair.b, pair.from_a, pair.from_b, pair.now)
                    || Network::send(&mut pair.b, &mut pair.a, pair.from_b, pair.from_a, pair.now)
                {
                }
            }
            // With both receive windows shut, hold the driver write queues too.
            for peer in [&mut pair.a, &mut pair.b] {
                assert!(peer.write(Bytes::from(vec![0x53; MIN_GRANT])).is_none());
            }
        };
        let measure = |live: &VecDeque<Network>| {
            let (mut receive, mut send, mut metadata) = (0, 0, 0);
            for peer in live.iter().flat_map(|pair| [&pair.a, &pair.b]) {
                let Peer::Live(p) = &peer.0 else { panic!() };
                let (rx, tx, descriptors) = p.association.queue_storage();
                assert!(rx <= p.grants.receive.amount());
                assert!(tx <= p.grants.send.amount());
                assert!(descriptors <= p.grants.send.amount() / 2);
                receive += rx;
                send += tx;
                metadata += descriptors;
            }
            assert!(receive <= live_budget && send <= live_budget);
            assert!(receive >= live_budget / 2 && send >= PAIRS * 2 * MIN_GRANT);
            eprintln!(
                "{count} sessions, 500 peers: receive {receive}, send {send}, send descriptors {metadata}"
            );
        };
        for pair in &mut live {
            fill(pair);
        }
        measure(&live);
        full();
        for i in PAIRS..2 * PAIRS {
            let mut old = live.pop_front().unwrap();
            for peer in [&mut old.a, &mut old.b] {
                let mut received = 0;
                while let Some(bytes) = peer.read() {
                    assert!(bytes.iter().all(|b| *b == 0x37));
                    received += bytes.len();
                }
                let Peer::Live(p) = &peer.0 else { panic!() };
                assert_eq!(received, p.grants.receive.amount() / 2);
            }
            drop(old);
            let mut replacement = open(i);
            fill(&mut replacement);
            live.push_back(replacement);
            full();
        }
        measure(&live);
        drop(live);
        for class in [Class::Receive, Class::Send] {
            assert!(pool.reserve(class, ceiling).is_some());
        }
    }
}

#[test]
#[ignore = "explicit, 1 GiB over the encrypted channel with 5% datagram loss"]
fn encrypted_gigabyte_echo_with_five_percent_loss() {
    gigabyte_echo(true);
}

#[test]
#[ignore = "explicit, 1 GiB encrypted echo without simulated loss"]
fn encrypted_gigabyte_echo_baseline() {
    gigabyte_echo(false);
}

fn gigabyte_echo(loss: bool) {
    const TOTAL: usize = 1 << 30;
    let mut net = Network::new(false);
    net.open();
    let block = Bytes::from((0..MIN_GRANT).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let mut pending = None;
    let (mut sent, mut read, mut packets, mut lost) = (0usize, 0usize, 0usize, 0usize);
    let mut buf = [0; dtls::MAX_DATAGRAM];
    let mut large = false;
    while read < TOTAL {
        assert_eq!(net.a.state(), State::Open, "echo stopped at {read}");
        assert_eq!(net.b.state(), State::Open, "echo stopped at {read}");
        if sent < TOTAL {
            let data = block.slice(sent % block.len()..);
            sent += data.len() - net.a.write(data).map_or(0, |rest| rest.len());
        }
        while let Some(bytes) = pending.take().or_else(|| net.b.read()) {
            pending = net.b.write(bytes);
            if pending.is_some() {
                break;
            }
        }
        let before = packets;
        for reverse in [false, true] {
            let (sender, receiver, from, to) = if reverse {
                (&mut net.b, &mut net.a, net.from_b, net.from_a)
            } else {
                (&mut net.a, &mut net.b, net.from_a, net.from_b)
            };
            while let Some((addr, size)) = sender.poll_datagram(&mut buf, net.now) {
                assert_eq!(addr, to);
                assert!(size <= dtls::MAX_DATAGRAM);
                large |= size > 1408;
                packets += 1;
                if loss && packets.is_multiple_of(20) {
                    lost += 1;
                } else {
                    receiver.receive(&mut buf[..size], from, net.now);
                }
            }
        }
        while let Some(bytes) = net.a.read() {
            let mut rest = &bytes[..];
            while !rest.is_empty() {
                let start = read % block.len();
                let n = rest.len().min(block.len() - start);
                assert_eq!(&rest[..n], &block[start..start + n]);
                read += n;
                rest = &rest[n..];
            }
        }
        if packets == before {
            net.advance();
        } else {
            net.now += Duration::from_millis(1);
            net.a.timeout(net.now);
            net.b.timeout(net.now);
        }
    }
    assert_eq!((sent, read), (TOTAL, TOTAL));
    assert!(large);
    assert_eq!(lost, if loss { packets / 20 } else { 0 });
    if loss {
        assert!(lost > 0);
        assert!(net.a.counters().retransmissions > 0 && net.b.counters().retransmissions > 0);
    }
    eprintln!("verified {read} bytes each way, {packets} datagrams, {lost} lost");
}

#[test]
fn connection_recovers_from_loss_reordering_and_duplication() {
    let mut net = Network::new(true);
    // Discard one connectivity check and the first ClientHello on the same
    // link. Keep pumping the reverse path, including any triggered checks.
    let mut lost_check = false;
    let mut lost_hello = false;
    while !lost_hello {
        assert!(!matches!(net.a.state(), State::Closed(_)));
        assert!(!matches!(net.b.state(), State::Closed(_)));
        let packet = Network::packet(&mut net.a, net.from_b, net.now);
        let sent = packet.is_some();
        if let Some(mut packet) = packet {
            match packet[0] {
                0 if !lost_check => lost_check = true,
                22 if packet[13] == 1 => lost_hello = true,
                _ => net.b.receive(&mut packet, net.from_a, net.now),
            }
        }
        if !Network::send(&mut net.b, &mut net.a, net.from_b, net.from_a, net.now) && !sent {
            net.advance();
        }
    }
    assert!(lost_check);
    net.open();
    let initial = net.a.counters();
    assert!(initial.retransmissions > 0);
    let drops = net.b.counters().dropped_packets;
    let payload = Bytes::from(
        (0..16_384_u16)
            .flat_map(u16::to_be_bytes)
            .collect::<Vec<_>>(),
    );
    assert!(net.a.write(payload.clone()).is_none());

    // Select full-size encrypted packets without inspecting any plaintext.
    // Lose the first, hold the second and deliver the third twice before it.
    let mut next = || loop {
        let mut packet = Network::packet(&mut net.a, net.from_b, net.now).unwrap();
        if packet[0] == 23 && packet.len() >= sctp::MTU {
            break packet;
        }
        net.b.receive(&mut packet, net.from_a, net.now);
    };
    let _lost = next();
    let mut second = next();
    let mut third = next();
    let mut duplicate = third.clone();
    for packet in [&mut third, &mut duplicate, &mut second] {
        net.b.receive(packet, net.from_a, net.now);
        assert!(net.b.read().is_none());
    }
    assert_eq!(net.b.counters().dropped_packets, drops + 1);

    let mut received = vec![];
    while received.len() < payload.len() {
        net.step();
        assert_eq!(net.a.state(), State::Open);
        assert_eq!(net.b.state(), State::Open);
        while let Some(bytes) = net.b.read() {
            received.extend_from_slice(&bytes);
        }
    }
    assert_eq!(received, payload);
    assert!(net.a.counters().retransmissions > initial.retransmissions);
    net.a.close(net.now);
    while !matches!(net.a.state(), State::Closed(_)) || !matches!(net.b.state(), State::Closed(_)) {
        net.step();
    }
    for peer in [&mut net.a, &mut net.b] {
        assert!(matches!(
            peer.state(),
            State::Closed(Reason::Shutdown | Reason::PeerClosed)
        ));
        assert!(peer.read().is_none());
    }
}

#[test]
fn routed_packet_limit_includes_ip_udp_dtls_and_survives_a_lost_fragment() {
    for mtu in [1000, 1220, 1280, 1420, 1500] {
        let mut net = Network::new(false);
        net.a.set_link_mtu(Some(mtu));
        net.b.set_link_mtu(Some(mtu));
        net.open();
        let payload = Bytes::from(vec![0x72; 32768]);
        assert!(net.a.write(payload.clone()).is_none());
        let mut received = Vec::new();
        let mut lost = false;
        let mut largest = 0;
        while received.len() < payload.len() {
            let sent = Network::packet(&mut net.a, net.from_b, net.now);
            let idle = sent.is_none();
            if let Some(mut packet) = sent {
                largest = largest.max(packet.len());
                assert!(packet.len() + 48 <= usize::from(mtu));
                if !lost && packet.len() > 800 {
                    lost = true;
                } else {
                    net.b.receive(&mut packet, net.from_a, net.now);
                }
            }
            if !Network::send(&mut net.b, &mut net.a, net.from_b, net.from_a, net.now) && idle {
                net.advance();
            }
            while let Some(bytes) = net.b.read() {
                received.extend_from_slice(&bytes);
            }
            assert_eq!(net.a.state(), State::Open);
            assert_eq!(net.b.state(), State::Open);
        }
        assert!(lost);
        assert_eq!(received, payload);
        assert_eq!(largest == sctp::PROBE_MTU + dtls::OVERHEAD, mtu == 1500);
    }
}

// A peer's cookie is echoed whole, even past a small route limit, and only
// the datagram cap bounds it. 1136 bytes is the largest cookie an INIT-ACK may
// carry here, above the several hundred bytes the largest reference stack
// issues. DATA on the same route stays within the limit.
#[test]
fn a_peer_cookie_is_echoed_past_a_small_route_limit() {
    for cookie in [400, sctp::MTU - 16] {
        let mut net = Network::new(false);
        net.a.set_link_mtu(Some(320));
        net.b.set_link_mtu(Some(320));
        net.open();
        let Peer::Live(sender) = &mut net.a.0 else {
            panic!()
        };
        let limit = sender.datagram_limit;
        sender.association.echo_cookie(vec![0x5c; cookie]);
        let packet = Network::packet(&mut net.a, net.from_b, net.now).unwrap();
        assert_eq!(packet.len(), dtls::OVERHEAD + 16 + cookie);
        assert!(packet.len() > limit && packet.len() <= dtls::MAX_DATAGRAM);
        assert_eq!(net.a.state(), State::Open);

        assert!(net.a.write(Bytes::from(vec![0x72; 4096])).is_none());
        let mut sent = 0;
        while let Some(packet) = Network::packet(&mut net.a, net.from_b, net.now) {
            assert!(packet.len() <= limit);
            sent += 1;
        }
        assert!(sent > 1);
        assert_eq!(net.a.state(), State::Open);
    }
}

#[test]
fn small_mtu_carries_fragmented_certificates_in_both_roles() {
    for passive in [false, true] {
        let mut net = Network::new(passive);
        net.a.set_link_mtu(Some(320));
        net.b.set_link_mtu(Some(320));
        net.open();
        assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
        loop {
            net.step();
            if let Some(data) = net.b.read() {
                assert_eq!(data.as_ref(), PAYLOAD);
                break;
            }
            assert_eq!(net.b.state(), State::Open);
        }
    }
}

#[test]
fn impossible_mtu_refuses_even_the_first_ice_check() {
    let mut net = Network::new(false);
    net.a.set_link_mtu(Some(48));
    assert!(Network::packet(&mut net.a, net.from_b, net.now).is_none());
    assert_eq!(net.a.state(), State::Closed(Reason::LinkMtu));
}

#[test]
fn jumbo_links_keep_the_datagram_storage_limit() {
    let mut net = Network::new(false);
    net.a.set_link_mtu(Some(u16::MAX));
    let Peer::Live(sender) = &net.a.0 else {
        panic!()
    };
    assert_eq!(sender.datagram_limit, dtls::MAX_DATAGRAM);
}

#[test]
fn each_sctp_fragment_occupies_one_application_record() {
    let mut net = Network::new(false);
    net.open();
    let payload = Bytes::from(vec![0x42; 2 * (sctp::MTU - 28) + 4]);
    assert!(net.a.write(payload.clone()).is_none());
    let Peer::Live(receiver) = &mut net.b.0 else {
        panic!()
    };
    let mut result = vec![];
    let mut records = vec![];
    let mut datagram = vec![];
    while net.a.transmit(&mut datagram, net.now).is_some() {
        if datagram[0] != 23 {
            continue;
        }
        let len = u16::from_be_bytes([datagram[11], datagram[12]]);
        assert_eq!(datagram.len(), 13 + usize::from(len));
        receiver
            .dtls
            .receive(&mut datagram, net.now, |plain| {
                if plain[12] == 0 {
                    let chunk = usize::from(u16::from_be_bytes([plain[14], plain[15]]));
                    assert_eq!(plain.len(), 12 + chunk);
                    records.push(plain.len());
                    result.extend_from_slice(&plain[28..]);
                }
            })
            .unwrap();
    }
    assert_eq!(records, [sctp::MTU, sctp::MTU, 32]);
    assert_eq!(result, payload);
}

#[test]
fn reused_datagrams_match_fresh_packets_including_padding() {
    fn data_records(reuse: bool) -> Vec<Vec<u8>> {
        let mut net = Network::new(false);
        net.open();
        // The same setup seeds produce the same SCTP wire bytes. Compare
        // them after authentication, as DTLS uses fresh keys each time.
        for n in 1..=4 {
            assert!(net.a.write(Bytes::from(vec![n; n as usize])).is_none());
        }
        let Peer::Live(receiver) = &mut net.b.0 else {
            panic!()
        };
        let mut storage = [0xa5; dtls::MAX_DATAGRAM];
        let mut records = Vec::new();
        loop {
            let mut fresh;
            let packet = if reuse {
                let Some((to, n)) = net.a.poll_datagram(&mut storage, net.now) else {
                    break;
                };
                assert_eq!(to, net.from_b);
                &mut storage[..n]
            } else {
                let Some(data) = Network::packet(&mut net.a, net.from_b, net.now) else {
                    break;
                };
                fresh = data;
                &mut fresh[..]
            };
            if packet[0] == 23 {
                receiver
                    .dtls
                    .receive(packet, net.now, |plain| {
                        if plain[12] == 0 {
                            records.push(plain.to_vec());
                        }
                    })
                    .unwrap();
            }
        }
        records
    }

    let records = data_records(true);
    assert_eq!(records, data_records(false));
    assert_eq!(records.len(), 4);
    for (n, data) in (1..=4).zip(records) {
        assert_eq!(data.len(), 32);
        assert_eq!(&data[28..28 + n], vec![n as u8; n]);
        assert!(data[28 + n..].iter().all(|b| *b == 0));
    }
}

#[test]
fn encrypted_channel_in_both_dtls_roles_and_orderly_shutdown() {
    for passive in [false, true] {
        let mut net = Network::new(passive);
        assert_eq!(net.a.state(), State::Checking);
        assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_some());
        net.open();
        assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
        assert!(net.b.write(Bytes::from_static(PAYLOAD)).is_none());
        let mut left = None;
        let mut right = None;
        while left.is_none() || right.is_none() {
            net.step();
            left = left.or_else(|| net.a.read());
            right = right.or_else(|| net.b.read());
        }
        assert_eq!(left.unwrap().as_ref(), PAYLOAD);
        assert_eq!(right.unwrap().as_ref(), PAYLOAD);
        net.a.close(net.now);
        assert_eq!(net.a.state(), State::Closing);
        while !matches!(net.a.state(), State::Closed(_))
            || !matches!(net.b.state(), State::Closed(_))
        {
            net.step();
        }
        assert!(
            matches!(
                net.a.state(),
                State::Closed(Reason::Shutdown | Reason::PeerClosed)
            ),
            "{:?}",
            net.a.state()
        );
        assert!(
            matches!(
                net.b.state(),
                State::Closed(Reason::Shutdown | Reason::PeerClosed)
            ),
            "{:?}",
            net.b.state()
        );
        assert_eq!(net.a.deadline(), None);
        assert_eq!(net.b.deadline(), None);
    }
}

#[test]
fn unselected_pairs_remain_candidates_until_retired() {
    let mut net = Network::new(false);
    assert_eq!(net.a.remote(), None);
    assert!(net.a.has_candidate(net.from_b.addr()));
    assert!(!net.a.has_candidate(net.from_a.addr()));
    net.a.timeout(net.now + SETUP_TIME);
    assert!(!net.a.has_candidate(net.from_b.addr()));
}

#[test]
fn setup_timeout_preserves_ice_progress_after_releasing_the_transport() {
    use crate::{ice::IceProgress, stun};

    let expired = |peer: &mut Connection, start, progress| {
        assert_eq!(peer.timeout_ice(), None);
        peer.timeout(start + SETUP_TIME);
        assert_eq!(peer.state(), State::Closed(Reason::SetupTimeout));
        assert_eq!(peer.timeout_ice(), Some(progress));
    };
    let mut net = Network::new(false);
    let mut packet = Vec::new();
    assert_eq!(net.a.check(&mut packet, net.now), Some(net.from_b));
    let tx = stun::transaction(&packet).unwrap();
    *packet.last_mut().unwrap() ^= 1;
    net.b.receive(&mut packet, net.from_a, net.now);
    expired(&mut net.b, net.now, IceProgress::NoBinding);
    stun::role_conflict(&mut packet, tx, net.answer.integrity());
    net.a.receive(&mut packet, net.from_b, net.now);
    expired(&mut net.a, net.now, IceProgress::ErrorOnly);

    for nominate in [false, true] {
        let mut net = Network::new(false);
        let mut at = net.now;
        loop {
            assert_eq!(net.a.check(&mut packet, at), Some(net.from_b));
            net.b.receive(&mut packet, net.from_a, at);
            assert_eq!(net.b.transmit(&mut packet, at), Some(net.from_a));
            net.a.receive(&mut packet, net.from_b, at);
            if !nominate || net.a.remote().is_some() {
                break;
            }
            at = net.a.deadline().unwrap();
        }
        // A can start DTLS before nomination. B answered the checks but
        // never received a success for a check of its own.
        assert_eq!(net.a.state(), State::Securing);
        assert_eq!(net.b.state(), State::Checking);
        expired(&mut net.b, net.now, IceProgress::RequestOnly);
        expired(
            &mut net.a,
            net.now,
            if nominate {
                IceProgress::Nominated
            } else {
                IceProgress::Valid
            },
        );
    }
}

#[test]
fn a_setup_that_hears_nothing_for_ten_seconds_ends() {
    use crate::ice::IceProgress;

    let mut net = Network::new(false);
    let mut packet = Vec::new();
    assert_eq!(net.a.check(&mut packet, net.now), Some(net.from_b));
    let silent = net.now + SILENT_SETUP_TIME;
    assert!(net.a.deadline().is_some_and(|at| at <= silent));
    net.a.timeout(silent - Duration::from_millis(1));
    assert_eq!(net.a.state(), State::Checking);
    net.a.timeout(silent);
    assert_eq!(net.a.state(), State::Closed(Reason::SetupTimeout));
    assert_eq!(net.a.timeout_ice(), Some(IceProgress::NoBinding));
}

#[test]
fn a_setup_that_heard_the_remote_runs_to_the_full_setup_time() {
    let mut net = Network::new(false);
    let mut packet = Vec::new();
    // B hears A's check at once. A hears B's reply just before ten seconds.
    assert_eq!(net.a.check(&mut packet, net.now), Some(net.from_b));
    net.b.receive(&mut packet, net.from_a, net.now);
    assert_eq!(net.b.transmit(&mut packet, net.now), Some(net.from_a));
    let heard = net.now + SILENT_SETUP_TIME - Duration::from_millis(1);
    net.a.receive(&mut packet, net.from_b, heard);
    let late = net.now + SETUP_TIME - Duration::from_millis(1);
    for peer in [&mut net.a, &mut net.b] {
        peer.timeout(net.now + SILENT_SETUP_TIME);
        peer.timeout(late);
        assert!(
            !matches!(peer.state(), State::Closed(_)),
            "{:?}",
            peer.state()
        );
        peer.timeout(net.now + SETUP_TIME);
        assert_eq!(peer.state(), State::Closed(Reason::SetupTimeout));
    }
}

#[test]
fn slow_ice_does_not_spend_the_first_dtls_retry() {
    let mut net = Network::new(true);
    let mut packet = Vec::new();
    assert_eq!(net.a.check(&mut packet, net.now), Some(net.from_b));
    net.b.receive(&mut packet, net.from_a, net.now);
    assert_eq!(net.b.transmit(&mut packet, net.now), Some(net.from_a));
    let ready = net.now + Duration::from_secs(9);
    net.a.receive(&mut packet, net.from_b, ready);
    assert_eq!(net.a.transmit(&mut packet, ready), Some(net.from_b));
    assert_eq!(packet[0], 22);
    net.a.timeout(ready);
    assert!(net.a.transmit(&mut packet, ready).is_none());
    let retry = ready + Duration::from_secs(1);
    net.a.timeout(retry);
    assert_eq!(net.a.transmit(&mut packet, retry), Some(net.from_b));
    assert_eq!(packet[0], 22);
    net.a.timeout(net.now + SETUP_TIME);
    assert_eq!(net.a.state(), State::Closed(Reason::SetupTimeout));
}

#[test]
fn timeout_covers_all_stages_and_releases_grants() {
    let mut net = Network::new(false);
    let Peer::Live(peer) = &net.a.0 else { panic!() };
    let pool = peer.budget.clone();
    let occupied = pool
        .reserve(Class::Send, Class::Send.maximum() - 2 * MIN_GRANT)
        .unwrap();
    assert_eq!(net.a.grant(MIN_GRANT, MAX_SEND), (MIN_GRANT, MIN_GRANT));
    let mut packet = Vec::new();
    assert_eq!(net.a.check(&mut packet, net.now), Some(net.from_b));
    net.b.receive(&mut packet, net.from_a, net.now);
    assert_eq!(net.b.transmit(&mut packet, net.now), Some(net.from_a));
    net.a
        .receive(&mut packet, net.from_b, net.now + Duration::from_secs(9));
    assert_eq!(net.a.state(), State::Securing);
    net.a.timeout(net.now + SETUP_TIME);
    assert_eq!(net.a.state(), State::Closed(Reason::SetupTimeout));
    assert!(pool.reserve(Class::Send, MIN_GRANT).is_some());
    drop(occupied);
}

#[test]
fn consent_expiry_stops_every_transmission() {
    let mut net = Network::new(false);
    net.open();
    assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
    let expired = net.now + Duration::from_secs(30);
    let mut packet = Vec::new();
    assert!(net.a.transmit(&mut packet, expired).is_none());
    assert!(net.a.check(&mut packet, expired).is_none());
    assert_eq!(net.a.state(), State::Closed(Reason::Consent));
    assert_eq!(net.a.remote(), None);
}

#[test]
fn migration_requires_consent_and_preserves_the_admitted_ip() {
    use crate::stun;

    let mut net = Network::new(false);
    net.open();
    let username = format!("{}:{}", net.answer.ufrag(), net.offer.ufrag());
    assert_eq!(net.b.counters().address_changes, 0);
    let mut packet = Vec::new();
    for (step, address) in [addr(1, 1001), addr(3, 1002)].into_iter().enumerate() {
        let old = net.b.remote();
        stun::request(
            &mut packet,
            [step as u8; 12],
            &username,
            net.answer.integrity(),
            Some((true, 7)),
            true,
        );
        net.b.receive(&mut packet, address, net.now);
        assert_eq!(net.b.remote(), old);
        assert_eq!(net.b.counters().address_changes, step as u64);
        assert_eq!(net.b.transmit(&mut packet, net.now), Some(address));
        // The fresh nomination alone does not grant consent. Only the
        // successful response to our own check can activate a new pair.
        while net.b.check(&mut packet, net.now).is_none() {
            net.now = net.b.deadline().unwrap();
            net.b.timeout(net.now);
            while net.b.transmit(&mut packet, net.now).is_some() {}
        }
        let tx = stun::transaction(&packet).unwrap();
        stun::reply(&mut packet, tx, net.from_b.addr(), net.offer.integrity());
        net.b.receive(&mut packet, address, net.now);
        assert_eq!(net.b.counters().address_changes, 1);
        if step == 0 {
            assert_eq!(net.b.remote(), Some(address.addr()));
            assert_eq!(net.b.state(), State::Open);
        } else {
            assert_eq!(net.b.remote(), None);
            assert_eq!(net.b.state(), State::Closed(Reason::Consent));
        }
    }
}

#[test]
fn unverified_sender_cannot_consume_record() {
    let mut net = Network::new(false);
    net.open();
    assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
    let mut packet = Vec::new();
    loop {
        assert_eq!(net.a.transmit(&mut packet, net.now), Some(net.from_b));
        let mut duplicate = packet.clone();
        net.b.receive(&mut duplicate, addr(3, 1000), net.now);
        assert!(net.b.read().is_none());
        assert_eq!(packet, duplicate);
        net.b.receive(&mut packet, net.from_a, net.now);
        if let Some(bytes) = net.b.read() {
            assert_eq!(bytes.as_ref(), PAYLOAD);
            break;
        }
    }
}

#[test]
fn clean_eof_drains_bytes_and_releases_the_receive_grant() {
    let mut net = Network::new(false);
    net.open();
    let Peer::Live(peer) = &net.a.0 else { panic!() };
    let pool = peer.budget.clone();
    let sent = Bytes::from((0..4096).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    assert!(net.a.write(sent.clone()).is_none());
    net.a.close(net.now);
    while !matches!(net.a.state(), State::Closed(_)) || !matches!(net.b.state(), State::Closed(_)) {
        net.step();
    }
    assert!(matches!(
        net.b.state(),
        State::Closed(Reason::PeerClosed | Reason::Shutdown)
    ));
    assert!(net.b.remote().is_none());
    assert!(net.b.deadline().is_none());
    assert!(pool.reserve(Class::Send, Class::Send.maximum()).is_some());
    assert!(
        pool.reserve(Class::Receive, Class::Receive.maximum())
            .is_none()
    );
    let mut received = Vec::new();
    while let Some(bytes) = net.b.read() {
        received.extend_from_slice(&bytes);
    }
    assert_eq!(&received[..], sent.as_ref());
    assert!(
        pool.reserve(Class::Receive, Class::Receive.maximum())
            .is_some()
    );
}

#[test]
fn stream_bytes_count_when_read_and_when_held_after_an_orderly_close() {
    let mut net = Network::new(false);
    net.open();
    assert!(net.a.write(Bytes::from_static(&[1; 100])).is_none());
    let mut read = 0;
    while read < 100 {
        net.step();
        read += net.b.read().map_or(0, |bytes| bytes.len());
    }
    assert_eq!(net.b.counters().stream_received, 100);
    assert!(net.a.write(Bytes::from_static(&[2; 4096])).is_none());
    net.a.close(net.now);
    while !matches!(net.b.state(), State::Closed(_)) {
        net.step();
    }
    // Held for reading after the close, not yet read.
    assert_eq!(net.b.counters().stream_received, 4196);
    while net.b.read().is_some() {}
    assert_eq!(net.b.counters().stream_received, 4196);
}

#[test]
fn dtls_rotation_drains_the_current_message_and_closes_orderly() {
    for sending in [true, false] {
        let mut net = Network::new(false);
        net.open();
        let Peer::Live(peer) = &mut net.a.0 else {
            panic!()
        };
        peer.dtls.one_record_before_rotation(sending);
        let payload = Bytes::from(vec![0x68; 4096]);
        assert!(net.a.write(payload.clone()).is_none());
        while net.a.state() == State::Open {
            net.step();
        }
        assert_eq!(net.a.state(), State::Closing);
        assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_some());
        while !matches!(net.a.state(), State::Closed(_))
            || !matches!(net.b.state(), State::Closed(_))
        {
            net.step();
        }
        for peer in [&net.a, &net.b] {
            assert!(
                matches!(
                    peer.state(),
                    State::Closed(Reason::PeerClosed | Reason::Shutdown)
                ),
                "{:?}",
                peer.state()
            );
        }
        let mut delivered = Vec::new();
        while let Some(bytes) = net.b.read() {
            delivered.extend_from_slice(&bytes);
        }
        assert_eq!(delivered, payload);
    }
}

// A DTLS failure leaves one fatal alert on the selected path, sent once, and
// the peer reads it as fatal.
#[test]
fn dtls_failure_sends_one_fatal_alert_to_the_peer() {
    let mut net = Network::new(false);
    net.open();
    let Peer::Live(peer) = &mut net.b.0 else {
        panic!("unexpected close")
    };
    let mut record = peer.dtls.seal_unexpected();
    net.a.receive(&mut record, net.from_b, net.now);
    assert_eq!(
        net.a.state(),
        State::Closed(Reason::Dtls(dtls::Error::Unexpected))
    );
    let mut alert = Vec::new();
    assert_eq!(net.a.transmit(&mut alert, net.now), Some(net.from_b));
    assert_eq!(alert[0], 21);
    assert!(net.a.transmit(&mut Vec::new(), net.now).is_none());
    let mut slot = [0; dtls::MAX_DATAGRAM];
    assert!(net.a.poll_datagram(&mut slot, net.now).is_none());
    net.b.receive(&mut alert, net.from_a, net.now);
    assert_eq!(
        net.b.state(),
        State::Closed(Reason::Dtls(dtls::Error::PeerAlert))
    );
    assert!(net.b.transmit(&mut Vec::new(), net.now).is_none());
}

#[test]
fn closing_alert_bundled_with_finished_ends_setup() {
    let mut net = Network::new(false);
    while matches!(&net.a.0, Peer::Live(peer) if !peer.dtls.is_connected()) {
        net.step();
    }
    let Peer::Live(server) = &mut net.a.0 else {
        panic!("unexpected close")
    };
    let mut datagram = Vec::new();
    let mut record = Vec::new();
    while server.dtls.transmit(&mut record).unwrap() {
        datagram.extend_from_slice(&record);
    }
    assert!(!datagram.is_empty());
    server.dtls.close();
    assert!(server.dtls.transmit(&mut record).unwrap());
    datagram.extend_from_slice(&record);
    net.b.receive(&mut datagram, net.from_a, net.now);
    assert_eq!(net.b.state(), State::Closing);
    assert_eq!(net.b.transmit(&mut record, net.now), Some(net.from_a));
    assert_eq!(record[0], 21);
    assert_eq!(net.b.state(), State::Closed(Reason::PeerClosed));
}

#[test]
fn peer_abort_after_verified_download_survives_the_dtls_close_alert() {
    for passive in [false, true] {
        let mut net = Network::new(passive);
        net.open();
        let payload = Bytes::from((0..16_503).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        assert!(net.a.write(payload.clone()).is_none());
        let mut downloaded = Vec::new();
        while downloaded.len() < payload.len() {
            assert_eq!(net.a.state(), State::Open);
            assert_eq!(net.b.state(), State::Open);
            net.step();
            while let Some(bytes) = net.b.read() {
                downloaded.extend_from_slice(&bytes);
            }
        }
        assert_eq!(downloaded, payload);

        // Let the downloader's shutdown grace period expire. Deliver its
        // encrypted SCTP ABORT and close_notify before the sender can reply.
        net.b.close(net.now);
        net.now += Duration::from_secs(2);
        let mut packet = Vec::new();
        for record in [23, 21] {
            assert_eq!(net.b.transmit(&mut packet, net.now), Some(net.from_a));
            assert_eq!(packet[0], record);
            net.a.receive(&mut packet, net.from_b, net.now);
            assert_eq!(net.a.state(), State::Closing);
        }
        assert_eq!(
            net.b.state(),
            State::Closed(Reason::Sctp(sctp::Reason::Timeout))
        );
        assert_eq!(net.a.transmit(&mut packet, net.now), Some(net.from_b));
        assert_eq!(packet[0], 21);
        assert_eq!(
            net.a.state(),
            State::Closed(Reason::Sctp(sctp::Reason::PeerAbort))
        );
        assert!(net.a.deadline().is_none());
        assert!(net.a.transmit(&mut packet, net.now).is_none());
    }
}

#[test]
fn overdue_shutdown_aborts_before_pending_data() {
    let mut net = Network::new(false);
    net.open();
    assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
    net.a.close(net.now);
    // The driver has a writable socket before it processes the timer.
    let expired = net.now + Duration::from_secs(2);
    let mut packet = Vec::new();
    assert_eq!(net.a.transmit(&mut packet, expired), Some(net.from_b));
    net.b.receive(&mut packet, net.from_a, expired);
    assert!(net.b.read().is_none());
    assert_eq!(net.b.state(), State::Closing);
    assert_eq!(net.a.transmit(&mut packet, expired), Some(net.from_b));
    assert_eq!(packet[0], 21);
    assert_eq!(
        net.a.state(),
        State::Closed(Reason::Sctp(sctp::Reason::Timeout))
    );
    assert!(net.a.transmit(&mut packet, expired).is_none());
}

#[test]
fn receive_shrink_does_not_block_sender_growth() {
    let mut net = Network::new(true);
    net.open_at_minimum();
    assert_eq!(
        net.a.grant(2 * MIN_GRANT, MIN_GRANT),
        (2 * MIN_GRANT, MIN_GRANT)
    );
    // Advertise the larger window before lowering the target. The peer can
    // leave its side idle while we send a full grant in the other direction.
    while Network::send(&mut net.a, &mut net.b, net.from_a, net.from_b, net.now) {}
    assert_eq!(
        net.a.grant(MIN_GRANT, MIN_GRANT),
        (2 * MIN_GRANT, MIN_GRANT)
    );
    let _ = net.a.write(Bytes::from(vec![7; MIN_GRANT]));
    let Peer::Live(peer) = &net.a.0 else { panic!() };
    assert_eq!(peer.grants.receive.amount(), 2 * MIN_GRANT);
    assert_eq!(peer.grants.send.amount(), 2 * MIN_GRANT);
    assert_eq!(peer.grants.targets, (MIN_GRANT, 2 * MIN_GRANT));
}

#[test]
fn pressure_in_another_session_reclaims_drained_windows() {
    let mut net = Network::new(false);
    net.open_at_minimum();
    let Peer::Live(a) = &net.a.0 else { panic!() };
    let pool = a.budget.session();
    assert_eq!(
        net.a.grant(2 * MIN_GRANT, 2 * MIN_GRANT),
        (2 * MIN_GRANT, 2 * MIN_GRANT)
    );
    while Network::send(&mut net.a, &mut net.b, net.from_a, net.from_b, net.now) {}
    let held = [Class::Receive, Class::Send].map(|class| {
        pool.reserve(class, class.maximum() - 3 * MIN_GRANT)
            .unwrap()
    });
    assert!(Grants::new(&pool).is_err());
    // A previously advertised receive window remains spendable until consumed.
    assert!(net.b.write(Bytes::from(vec![1; MIN_GRANT])).is_none());
    let mut read = 0;
    while read < MIN_GRANT {
        net.step();
        assert_eq!(net.a.state(), State::Open);
        while let Some(bytes) = net.a.read() {
            read += bytes.len();
        }
    }
    assert!(Grants::new(&pool).is_ok());
    drop(held);
}

#[test]
fn adaptive_growth_leaves_room_for_another_setup() {
    let mut net = Network::new(false);
    net.open();
    let Peer::Live(a) = &net.a.0 else { panic!() };
    let pool = a.budget.session();
    let _held = pool
        .reserve(Class::Send, Class::Send.maximum() - 3 * MIN_GRANT)
        .unwrap();
    assert!(net.a.write(Bytes::from(vec![1; MIN_GRANT])).is_none());
    assert!(Grants::new(&pool).is_ok());
}

#[test]
fn fast_reader_grows_receive_grant_to_two_mib() {
    let mut net = Network::new(false);
    net.open_at_minimum();
    let mut pending = Some(Bytes::from(vec![42; MAX_RECEIVE]));
    let mut read = 0;
    let mut grant = MIN_GRANT;
    while read < MAX_RECEIVE {
        if let Some(bytes) = pending.take() {
            pending = net.a.write(bytes);
        }
        net.step();
        assert_eq!(net.a.state(), State::Open);
        assert_eq!(net.b.state(), State::Open);
        while let Some(bytes) = net.b.read() {
            read += bytes.len();
        }
        let Peer::Live(peer) = &net.b.0 else { panic!() };
        let current = peer.grants.receive.amount();
        if current != grant {
            assert_eq!(current, grant * 2);
            grant = current;
        }
    }
    assert_eq!(grant, MAX_RECEIVE);
}

#[test]
fn counters_track_drops_and_actual_resends_through_close() {
    let mut net = Network::new(false);
    net.open();
    // Finish the DCEP acknowledgements before isolating the DATA timer.
    while Network::send(&mut net.a, &mut net.b, net.from_a, net.from_b, net.now)
        || Network::send(&mut net.b, &mut net.a, net.from_b, net.from_a, net.now)
    {}
    let sent = net.a.counters();
    let received = net.b.counters();
    assert!(net.a.write(Bytes::from_static(PAYLOAD)).is_none());
    let mut packet = Vec::new();
    assert_eq!(net.a.transmit(&mut packet, net.now), Some(net.from_b));
    assert_eq!(packet[0], 23);
    net.b.receive(&mut packet, addr(3, 3000), net.now);
    let mut damaged = packet.clone();
    *damaged.last_mut().unwrap() ^= 1;
    net.b.receive(&mut damaged, net.from_a, net.now);
    assert_eq!(
        net.b.counters().dropped_packets,
        received.dropped_packets + 2
    );
    assert!(net.b.read().is_none());
    let retry = net.a.deadline().unwrap();
    net.a.timeout(retry);
    assert_eq!(net.a.counters(), sent);
    assert_eq!(net.a.transmit(&mut packet, retry), Some(net.from_b));
    assert_eq!(net.a.counters().retransmissions, sent.retransmissions + 1);
    let mut duplicate = packet.clone();
    net.b.receive(&mut packet, net.from_a, retry);
    net.b.receive(&mut duplicate, net.from_a, retry);
    assert_eq!(
        net.b.counters().dropped_packets,
        received.dropped_packets + 3
    );
    assert_eq!(net.b.read().unwrap().as_ref(), PAYLOAD);
    for peer in [&mut net.a, &mut net.b] {
        let live = peer.counters();
        let expired = retry + Duration::from_secs(30);
        peer.timeout(expired);
        assert_eq!(peer.state(), State::Closed(Reason::Consent));
        peer.receive(&mut [], net.from_a, expired);
        assert_eq!(peer.counters(), live);
    }
}

#[test]
fn counters_distinguish_checks_and_handshake_retries() {
    let mut net = Network::new(true);
    let mut packet = Vec::new();
    assert_eq!(net.a.check(&mut packet, net.now), Some(net.from_b));
    assert_eq!(net.a.counters().retransmissions, 0);
    let second = net.a.deadline().unwrap();
    assert_eq!(net.a.check(&mut packet, second), Some(net.from_b));
    assert_eq!(net.a.counters().retransmissions, 1);
    net.b.receive(&mut packet, net.from_a, second);
    assert_eq!(net.b.transmit(&mut packet, second), Some(net.from_a));
    net.a.receive(&mut packet, net.from_b, second);
    assert_eq!(net.a.transmit(&mut packet, second), Some(net.from_b));
    assert_eq!(packet[0], 22);
    assert_eq!(net.a.counters().retransmissions, 1);
    let retry = second + Duration::from_secs(1);
    net.a.timeout(retry);
    assert_eq!(net.a.transmit(&mut packet, retry), Some(net.from_b));
    assert_eq!(net.a.counters().retransmissions, 2);
}
