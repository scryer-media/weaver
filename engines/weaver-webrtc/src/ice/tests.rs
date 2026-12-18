// SPDX-License-Identifier: GPL-3.0-or-later
use super::*;
fn candidate(n: u8) -> Allowed {
    Allowed::check(([8, 8, 8, n], 6000).into(), |_| true).unwrap()
}
fn pair(now: Instant) -> (Ice, Ice) {
    let a = Description::local([1; 24], [9; 32], None, &[candidate(1)]);
    let b = Description::local([2; 24], [3; 32], Some(&a), &[candidate(2)]);
    let budget = Arc::new(Budget::default());
    (
        Ice::new(
            SentOffer::new(a.clone()),
            b.clone(),
            true,
            [4; 32],
            now,
            budget.clone(),
            |_| true,
        ),
        Ice::new(SentOffer::new(b), a, false, [5; 32], now, budget, |_| true),
    )
}
// The tie-breaker every check carries is not drawn from the key's bytes, and
// it differs from each transaction id the same key produces.
#[test]
fn the_tie_breaker_is_not_the_check_key() {
    let now = Instant::now();
    let mut entropy = [0; 32];
    for (i, byte) in entropy.iter_mut().enumerate() {
        *byte = i as u8 + 1;
    }
    let a = Description::local([1; 24], [9; 32], None, &[candidate(1)]);
    let b = Description::local([2; 24], [3; 32], Some(&a), &[candidate(2)]);
    let mut ice = Ice::new(
        SentOffer::new(a),
        b,
        true,
        entropy,
        now,
        Arc::default(),
        |_| true,
    );
    let tie = ice.tie.to_be_bytes();
    assert!(entropy.windows(8).all(|w| w != tie));
    for _ in 0..4 {
        assert_ne!(ice.nonce()[..8], tie);
    }
}
#[test]
fn unknown_mandatory_attributes_get_a_signed_420() {
    let now = Instant::now();
    let (mut a, b) = pair(now);
    let tx = [7; 12];
    let attrs = [
        (6, b.username.as_bytes()),
        (0x7777, &[][..]),
        (0xfefe, &[][..]),
        (0x7778, &[][..]),
    ];
    let mut response = Vec::new();
    for password in ["wrong", a.local.password.as_str()].map(str::to_owned) {
        let packet = stun::signed_fixture(1, tx, &attrs, &password);
        assert_eq!(
            a.receive(&packet, candidate(2), now, &mut response),
            password != "wrong"
        );
    }
    assert_eq!(stun::transaction(&response), Some(tx));
    assert_eq!(
        stun::authenticate(&response, &a.local.password)
            .unwrap()
            .error,
        Some(420)
    );
    assert!(
        response
            .windows(8)
            .any(|b| b == [0, 10, 0, 4, 0x77, 0x77, 0x77, 0x78])
    );
    assert!(a.selected(now).is_none());
}

#[test]
fn consent_revocation_requires_authenticated_matching_response() {
    let now = Instant::now();
    let (mut a, _) = pair(now);
    let mut packet = Vec::new();
    a.pairs[0].consent = Some(now + EXPIRY);
    a.choose(0, now);
    let at = now + Duration::from_secs(7);
    let addr = candidate(2);
    assert_eq!(a.consent(&mut packet, at), Some(addr));
    let tx = stun::transaction(&packet).unwrap();
    let mut response = Vec::new();
    stun::reply(
        &mut response,
        tx,
        addr.addr(),
        &stun::integrity_key("wrong"),
    );
    a.receive(&response, addr, at, &mut packet);
    assert_eq!(a.pairs[0].consent, Some(now + EXPIRY));
    let password = a.remote.password.to_string();
    for (id, key, closed) in [
        ([1; 12], password.as_str(), false),
        (tx, "wrong", false),
        (tx, password.as_str(), true),
    ] {
        let forbidden = stun::signed_fixture(0x111, id, &[(9, b"\x00\x00\x04\x03Forbidden")], key);
        a.receive(&forbidden, addr, at, &mut packet);
        assert_eq!(a.closed(), closed);
    }
    assert_eq!(a.selected(at), None);
}

#[test]
fn consent_keeps_a_role_requiring_peer_open_for_over_a_minute() {
    let now = Instant::now();
    let (a, b) = pair(now);
    for (mut ours, peer) in [(a, candidate(2)), (b, candidate(1))] {
        ours.pairs[0].consent = Some(now + EXPIRY);
        ours.choose(0, now);
        let mut packet = vec![];
        let mut reply = vec![];
        for t in 1..=70 {
            let at = now + Duration::from_secs(t);
            if ours.consent(&mut packet, at).is_some() {
                let m = stun::authenticate(&packet, &ours.remote.password).unwrap();
                if m.controlling == Some(ours.controlling) && m.priority.is_some() && !m.nominate {
                    stun::reply(
                        &mut reply,
                        stun::transaction(&packet).unwrap(),
                        ours.local.candidates[0].address,
                        ours.remote.integrity(),
                    );
                    ours.receive(&reply, peer, at, &mut packet);
                }
            }
            assert_eq!(ours.selected(at), Some(peer), "consent lost after {t}s");
        }
    }
}

#[test]
fn crossed_checks_keep_the_original_signed_success() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now);
    let (mut left, mut right) = (vec![], vec![]);
    // Independent endpoints have separate global pacers.
    b.budget = Arc::default();
    let (mut to_a, mut to_b) = (vec![], vec![]);
    a.check(&mut left, now).unwrap();
    b.check(&mut right, now).unwrap();
    let crossed = now + PACE;
    assert!(a.receive(&right, candidate(2), crossed, &mut to_b));
    assert!(b.receive(&left, candidate(1), crossed, &mut to_a));
    // Both drivers send the triggered check before either original
    // reply makes the return trip.
    a.check(&mut left, crossed).unwrap();
    b.check(&mut right, crossed).unwrap();
    let later = crossed + PACE;
    a.receive(&to_a, candidate(2), later, &mut vec![]);
    b.receive(&to_b, candidate(1), later, &mut vec![]);
    assert_eq!(a.path(later), Some(candidate(2)));
    assert_eq!(b.path(later), Some(candidate(1)));
    a.check(&mut left, later).unwrap();
    assert!(b.receive(&left, candidate(1), later, &mut to_a));
    a.receive(&to_a, candidate(2), later, &mut vec![]);
    assert_eq!(a.selected(later), Some(candidate(2)));
    assert_eq!(b.selected(later), Some(candidate(1)));
}

#[test]
fn superseded_check_expires_from_its_own_send_time() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now);
    let (mut out, mut reply) = (vec![], vec![]);
    a.check(&mut out, now).unwrap();
    assert!(b.receive(&out, candidate(1), now, &mut reply));
    let later = now + PACE;
    b.check(&mut out, later).unwrap();
    assert!(a.receive(&out, candidate(2), later, &mut vec![]));
    a.check(&mut out, later + PACE).unwrap();
    a.receive(&reply, candidate(2), now + EXPIRY, &mut vec![]);
    assert_eq!(a.path(now + EXPIRY), None);
}

#[test]
fn early_addresses_charge_signalling_until_offer_release() {
    use crate::budget::Class;
    let now = Instant::now();
    let (a, mut b) = pair(now);
    let budget = a.budget.session();
    let mut offer = SentOffer::new(a.local);
    let mut check = Vec::new();
    b.check(&mut check, now).unwrap();
    let cap = Class::Signalling.maximum();
    let full = budget.reserve(Class::Signalling, cap).unwrap();
    assert!(!offer.early(&check, candidate(1), &mut vec![], &a.budget, now));
    assert_eq!(offer.early.capacity(), 0);
    drop(full);
    for i in 1..=16 {
        assert!(offer.early(&check, candidate(i), &mut vec![], &a.budget, now));
    }
    let used = offer.early.capacity() * size_of::<(Allowed, String, u32)>()
        + offer
            .early
            .iter()
            .map(|(_, name, _)| name.capacity())
            .sum::<usize>();
    assert!(budget.reserve(Class::Signalling, cap - used + 1).is_none());
    let _remaining = budget.reserve(Class::Signalling, cap - used).unwrap();
    assert!(offer.early(&check, candidate(1), &mut vec![], &a.budget, now));
    drop(_remaining);
    drop(offer);
    assert!(budget.reserve(Class::Signalling, cap).is_some());
}

#[test]
fn request_limits_apply_before_signature_checks() {
    let now = Instant::now();
    let session = Arc::new(Budget::default());
    let (mut request, mut out) = (vec![], vec![]);
    crate::budget::work::take();
    for source in 1..=21 {
        let (a, mut b) = pair(now);
        b.check(&mut request, now).unwrap();
        let mut offer = SentOffer::new(a.local);
        let from = candidate(source);
        for burst in 0..=100 {
            assert_eq!(
                offer.early(&request, from, &mut out, &session, now),
                source <= 20 && burst < 100
            );
        }
    }
    let sample = crate::budget::work::take().request;
    eprintln!("STUN burst, {sample:?}");
    assert_eq!(sample.calls, 2000);
}

// A peer that knows one connection's username floods it from many addresses
// with bad signatures. That connection spends only its own share of the
// session's request window, and another connection's checks are answered in
// the same second.
#[test]
fn one_connection_cannot_spend_the_session_request_window() {
    let now = Instant::now();
    let session = Arc::new(Budget::default());
    let (mut flooded, peer) = pair(now);
    let (mut other, mut other_peer) = pair(now);
    flooded.budget = session.clone();
    other.budget = session.clone();
    let forged = stun::signed_fixture(1, [7; 12], &[(6, peer.username.as_bytes())], "wrong");
    let mut out = vec![];
    crate::budget::work::take();
    for source in 0..40u8 {
        let from = Allowed::check(([9, 9, 9, source], 6000).into(), |_| true).unwrap();
        for _ in 0..100 {
            assert!(!flooded.receive(&forged, from, now, &mut out));
        }
    }
    assert_eq!(
        crate::budget::work::take().request.calls,
        crate::budget::Share::LIMIT
    );
    let mut check = vec![];
    other_peer.check(&mut check, now).unwrap();
    assert!(other.receive(&check, candidate(2), now, &mut out));
    assert_eq!(crate::budget::work::take().request.calls, 1);
}

#[test]
fn mixed_stun_authentication_is_bounded_across_live_peers_and_early_offers() {
    let start = Instant::now();
    let now = start + Duration::from_secs(7);
    let pool = Budget::default();
    let sessions = (0..8).map(|_| pool.session()).collect::<Vec<_>>();
    let shard = |index: u8| {
        let mut counts = Vec::new();
        let (mut check, mut bad, mut out) = (vec![], vec![], vec![]);
        crate::budget::work::take();
        for session in &sessions {
            for source in 1 + index * 3..=3 + index * 3 {
                let (mut a, mut b) = pair(start);
                let from = candidate(source);
                a.budget = session.clone();
                a.pairs[0].addr = from;
                a.pairs[0].consent = Some(start + EXPIRY);
                a.choose(0, start);
                assert_eq!(a.consent(&mut check, now), Some(from));
                let tx = stun::transaction(&check).unwrap();
                stun::reply(
                    &mut bad,
                    tx,
                    candidate(1).addr(),
                    &stun::integrity_key("wrong"),
                );
                let forbidden = stun::signed_fixture(0x111, tx, &[(9, b"\0\0\x04\x03")], "wrong");
                b.check(&mut check, now).unwrap();
                let mut offer = SentOffer::new(a.local.clone());
                for _ in 0..125 {
                    offer.early(&check, candidate(source + 32), &mut out, session, now);
                    a.receive(&check, from, now, &mut out);
                    a.receive(&bad, from, now, &mut out);
                    a.receive(&forbidden, from, now, &mut out);
                }
                assert_eq!(a.selected(now), Some(from));
                assert_eq!(a.pairs[0].consent, Some(start + EXPIRY));
            }
            let work = crate::budget::work::take();
            counts.push((work.request.calls, work.reply.calls));
        }
        counts
    };
    let mut totals = [(0, 0); 8];
    std::thread::scope(|scope| {
        let workers = (0..8)
            .map(|i| scope.spawn(move || shard(i)))
            .collect::<Vec<_>>();
        for worker in workers {
            for (total, (requests, replies)) in totals.iter_mut().zip(worker.join().unwrap()) {
                total.0 += requests;
                total.1 += replies;
            }
        }
    });
    eprintln!("96000 STUN inputs, per-session (request, reply) MACs: {totals:?}");
    assert_eq!(totals, [(4000, 4000); 8]);
}

#[test]
fn synchronized_consent_renewals_survive_full_early_request_window() {
    let start = Instant::now();
    let session = Budget::default().session();
    let now = start + Duration::from_secs(7);
    for source in 1..=20 {
        for _ in 0..100 {
            assert!(session.request(candidate(source).addr().ip(), false, now));
        }
    }
    assert!(!session.request(candidate(21).addr().ip(), false, now));
    let (mut check, mut reply, mut out) = (vec![], vec![], vec![]);
    crate::budget::work::take();
    for index in 0..1024u16 {
        let [hi, lo] = index.to_be_bytes();
        let from = Allowed::check(([11, 1, hi, lo], 6000).into(), |_| true).unwrap();
        let (mut a, mut b) = pair(start);
        a.budget = session.clone();
        a.pairs[0].addr = from;
        a.pairs[0].consent = Some(start + EXPIRY);
        a.choose(0, start);
        b.check(&mut check, now).unwrap();
        assert!(a.receive(&check, from, now, &mut out));
        assert_eq!(a.consent(&mut check, now), Some(from));
        assert!(b.receive(&check, candidate(1), now, &mut reply));
        assert!(matches!(
            a.receive_binding(&reply, from, now, &mut out),
            Binding::Handled
        ));
        assert!(matches!(
            a.receive_binding(&reply, from, now, &mut out),
            Binding::Dropped
        ));
        assert_eq!(a.pairs[0].consent, Some(now + EXPIRY));
    }
    let work = crate::budget::work::take();
    // Both sides authenticate a request. Only the first reply reaches a MAC.
    assert_eq!((work.request.calls, work.reply.calls), (2048, 1024));
}

#[test]
fn one_peer_cannot_spend_the_session_revocation_budget() {
    let start = Instant::now();
    let now = start + Duration::from_secs(7);
    let from = candidate(2);
    let (mut a, _) = pair(start);
    a.pairs[0].consent = Some(start + EXPIRY);
    a.choose(0, start);
    let mut packet = vec![];
    assert_eq!(a.consent(&mut packet, now), Some(from));
    let tx = stun::transaction(&packet).unwrap();
    let error = |key| stun::signed_fixture(0x111, tx, &[(9, b"\0\0\x04\x03")], key);
    let bad = error("wrong");
    crate::budget::work::take();
    for _ in 0..2500 {
        a.receive(&bad, from, now, &mut packet);
    }
    assert_eq!(crate::budget::work::take().reply.calls, 100);
    assert_eq!(a.selected(now), Some(from));
    let valid = error(&a.remote.password);
    a.receive(&valid, from, now + Duration::from_millis(20), &mut packet);
    assert!(a.closed());
    assert_eq!(crate::budget::work::take().reply.calls, 1);
}

#[test]
fn reply_pressure_preserves_consent_transactions_and_revocation_capacity() {
    let start = Instant::now();
    let now = start + Duration::from_secs(7);
    let session = Budget::default().session();
    let (mut packet, mut out) = (vec![], vec![]);
    let mut selected = |from| {
        let (mut a, _) = pair(start);
        a.budget = session.clone();
        a.pairs[0].addr = from;
        a.pairs[0].consent = Some(start + EXPIRY);
        a.choose(0, start);
        a.consent(&mut packet, now).unwrap();
        (a, stun::transaction(&packet).unwrap())
    };
    crate::budget::work::take();
    for source in 1..=20 {
        let from = candidate(source);
        let (mut a, tx) = selected(from);
        let mut wrong = vec![];
        stun::reply(
            &mut wrong,
            tx,
            candidate(1).addr(),
            &stun::integrity_key("wrong"),
        );
        for _ in 0..125 {
            a.receive(&wrong, from, now, &mut out);
        }
        let revoke = stun::signed_fixture(0x111, tx, &[(9, b"\0\0\x04\x03")], &a.remote.password);
        a.receive(&revoke, from, now, &mut out);
        assert!(a.closed());
    }
    assert_eq!(crate::budget::work::take().reply.calls, 2020);
    let from = candidate(21);
    let (mut a, tx) = selected(from);
    let mut valid = vec![];
    stun::reply(&mut valid, tx, candidate(1).addr(), a.remote.integrity());
    let refill = now + Duration::from_secs(1);
    a.receive(&valid, from, refill - Duration::from_nanos(1), &mut out);
    assert_eq!(crate::budget::work::take().reply.calls, 0);
    assert_eq!(a.pairs[0].consent, Some(start + EXPIRY));
    a.receive(&valid, from, refill, &mut out);
    a.receive(&valid, from, refill, &mut out);
    assert_eq!(a.pairs[0].consent, Some(refill + EXPIRY));
    assert_eq!(crate::budget::work::take().reply.calls, 1);
}

#[test]
fn unusable_reply_shapes_do_not_spend_a_mac_or_retire_the_check() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now);
    let (mut request, mut response) = (vec![], vec![]);
    a.check(&mut request, now).unwrap();
    assert!(b.receive(&request, candidate(1), now, &mut response));
    let id = stun::transaction(&request).unwrap();
    let key = a.remote.password.clone();
    let missing_mapping = stun::signed_fixture(0x101, id, &[], &key);
    let unsupported =
        stun::signed_fixture(0x111, id, &[(9, b"\0\0\x04\x14Unknown Attribute")], &key);
    // An out-of-range two-digit number must not carry into the class.
    let invalid_number = stun::signed_fixture(0x111, id, &[(9, &[0, 0, 3, 103])], &key);
    crate::budget::work::take();
    assert!(matches!(
        a.receive_binding(&response, candidate(3), now, &mut request),
        Binding::Dropped
    ));
    for packet in [missing_mapping, unsupported, invalid_number] {
        assert!(matches!(
            a.receive_binding(&packet, candidate(2), now, &mut request),
            Binding::Dropped
        ));
    }
    assert_eq!(crate::budget::work::take().reply.calls, 0);
    a.receive(&response, candidate(2), now, &mut request);
    assert_eq!(a.path(now), Some(candidate(2)));
    assert_eq!(crate::budget::work::take().reply.calls, 1);
}

#[test]
fn successful_check_retires_its_reply_before_another_signature_check() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now);
    let (mut request, mut response) = (vec![], vec![]);
    a.check(&mut request, now).unwrap();
    assert!(b.receive(&request, candidate(1), now, &mut response));
    crate::budget::work::take();
    for _ in 0..2 {
        a.receive(&response, candidate(2), now, &mut request);
    }
    assert_eq!(a.path(now), Some(candidate(2)));
    assert_eq!(crate::budget::work::take().reply.calls, 1);
}

#[test]
fn repeated_inbound_checks_do_not_restart_the_unanswered_budget() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now);
    let (mut request, mut out) = (vec![], vec![]);
    b.check(&mut request, now).unwrap();
    let mut sent = 0;
    for n in 0..20 {
        let at = now + PACE * n;
        assert!(a.receive(&request, candidate(2), at, &mut out));
        sent += usize::from(a.check(&mut out, at).is_some());
    }
    assert_eq!(sent, 7);
    assert_eq!(a.path(now + PACE * 20), None);
}

#[test]
fn inbound_check_preempts_backoff_but_respects_pacing() {
    let now = Instant::now();
    let (mut a, b) = pair(now);
    let mut out = vec![];
    for ms in [0, 500, 1500, 3500] {
        a.check(&mut out, now + Duration::from_millis(ms)).unwrap();
    }
    let mut request = vec![];
    stun::request(
        &mut request,
        [7; 12],
        &b.username,
        a.local.integrity(),
        Some((false, b.tie)),
        false,
    );
    let at = now + Duration::from_millis(3510);
    assert!(a.receive(&request, candidate(2), at, &mut out));
    assert_eq!(a.check(&mut out, at), None);
    let due = now + Duration::from_millis(3550);
    assert_eq!(a.check(&mut out, due), Some(candidate(2)));
    assert_eq!(a.deadline(due), Some(due + Duration::from_millis(500)));
}

#[test]
fn conflicting_roles_use_signed_487_and_switch_the_losing_peer() {
    for controlling in [true, false] {
        let now = Instant::now();
        let (mut a, mut b) = pair(now);
        a.controlling = controlling;
        b.controlling = controlling;
        a.tie = if controlling { 1 } else { 2 };
        b.tie = if controlling { 2 } else { 1 };
        let mut out = vec![];
        let mut response = vec![];
        a.check(&mut out, now).unwrap();
        assert!(b.receive(&out, candidate(1), now, &mut response));
        assert_eq!(
            stun::authenticate(&response, &b.local.password)
                .unwrap()
                .error,
            Some(487)
        );
        let tie = a.tie;
        a.receive(&response, candidate(2), now, &mut out);
        assert_ne!(a.tie, tie);
        assert_ne!(a.controlling, controlling);
        a.check(&mut out, now + PACE).unwrap();
        assert_eq!(
            stun::authenticate(&out, &b.local.password)
                .unwrap()
                .controlling,
            Some(!controlling)
        );
        a.receive(&response, candidate(2), now + PACE, &mut out);
        assert_ne!(a.controlling, controlling);
    }
}

#[test]
fn inbound_conflict_switches_role_when_the_peer_wins() {
    for controlling in [true, false] {
        let now = Instant::now();
        let (mut a, b) = pair(now);
        a.controlling = controlling;
        a.tie = 5;
        let mut req = vec![];
        let mut out = vec![];
        stun::request(
            &mut req,
            [6; 12],
            &b.username,
            a.local.integrity(),
            Some((controlling, if controlling { 6 } else { 4 })),
            false,
        );
        assert!(a.receive(&req, candidate(2), now, &mut out));
        assert_eq!(
            stun::authenticate(&out, &a.local.password).unwrap().kind,
            0x101
        );
        assert_ne!(a.controlling, controlling);
    }
}

#[test]
fn incoming_checks_cannot_refresh_consent() {
    let now = Instant::now();
    let (mut a, mut b) = pair(now);
    let mut packet = vec![];
    let mut reply = vec![];
    for tick in [0, 50] {
        let at = now + Duration::from_millis(tick);
        assert_eq!(a.check(&mut packet, at), Some(candidate(2)));
        assert!(b.receive(&packet, candidate(1), at, &mut reply));
        assert!(!a.receive(&reply, candidate(3), at, &mut vec![]));
        assert!(a.selected(at).is_none());
        a.receive(&reply, candidate(2), at, &mut vec![]);
    }
    let start = now + PACE;
    assert_eq!(a.selected(start), Some(candidate(2)));
    for tick in 1..30 {
        let at = start + Duration::from_secs(tick);
        stun::request(
            &mut packet,
            [tick as u8; 12],
            &b.username,
            b.remote.integrity(),
            None,
            false,
        );
        assert!(a.receive(&packet, candidate(2), at, &mut reply));
        a.consent(&mut packet, at);
    }
    a.timeout(start + EXPIRY);
    assert!(a.closed());
    assert_eq!(a.selected(start + EXPIRY), None);
    assert!(a.check(&mut packet, start + EXPIRY).is_none());
}
#[test]
fn early_check_requires_matching_credentials_and_does_not_grant_consent() {
    let now = Instant::now();
    let (a, mut b) = pair(now);
    let mut sent = SentOffer::new(a.local.clone());
    let mut packet = vec![];
    b.check(&mut packet, now).unwrap();
    let mut out = vec![];
    assert!(sent.early(&packet, candidate(2), &mut out, &a.budget, now));
    packet[15] ^= 1;
    assert!(!sent.early(&packet, candidate(2), &mut out, &a.budget, now));
    let mut remote = b.local;
    remote.candidates = (3..=18)
        .map(|n| crate::sdp::Candidate {
            address: candidate(n).addr(),
            priority: 100,
        })
        .collect();
    let mut ice = Ice::new(sent, remote, true, [3; 32], now, Arc::default(), |_| true);
    assert_eq!(ice.path(now), None);
    assert_eq!(ice.check(&mut out, now), Some(candidate(2)));
}
#[test]
fn pair_priority_changes_with_the_controlling_role() {
    let now = Instant::now();
    let (mut ice, _) = pair(now);
    ice.local.candidates[0].priority = 42;
    ice.pairs[0].remote_priority = 17;
    assert_eq!(ice.priority(&ice.pairs[0]), (17u64 << 32) + 85);
    ice.switch_role(now);
    assert_eq!(ice.priority(&ice.pairs[0]), (17u64 << 32) + 84);
    ice.pairs[0].remote_priority = 42;
    assert_eq!(ice.priority(&ice.pairs[0]), (42u64 << 32) + 84);
}

#[test]
fn triggered_check_runs_first_but_higher_priority_pair_wins_nomination() {
    let now = Instant::now();
    let (a, mut b) = pair(now);
    let mut offer = SentOffer::new(a.local);
    let (mut check, mut response) = (vec![], vec![]);
    b.check(&mut check, now).unwrap();
    // The peer-reflexive address arrives before the higher-priority
    // advertised host. Both respond before regular nomination.
    assert!(offer.early(&check, candidate(3), &mut response, &a.budget, now));
    let mut ice = Ice::new(offer, b.local, true, [3; 32], now, Arc::default(), |_| true);
    for (i, addr) in [candidate(3), candidate(2)].into_iter().enumerate() {
        let at = now + PACE * i as u32;
        assert_eq!(ice.check(&mut check, at), Some(addr));
        let tx = stun::transaction(&check).unwrap();
        stun::reply(
            &mut response,
            tx,
            candidate(1).addr(),
            ice.remote.integrity(),
        );
        ice.receive(&response, addr, at, &mut check);
    }
    assert_eq!(ice.check(&mut check, now + PACE * 2), Some(candidate(2)));
    assert!(
        stun::authenticate(&check, &ice.remote.password)
            .unwrap()
            .nominate
    );
}

#[test]
fn expired_consent_transaction_cannot_extend_a_later_grant() {
    let now = Instant::now();
    let (mut a, b) = pair(now);
    a.pairs[0].consent = Some(now + EXPIRY);
    a.choose(0, now);
    let (mut check, mut stale, mut fresh) = (vec![], vec![], vec![]);
    let first = a.refresh;
    a.consent(&mut check, first).unwrap();
    stun::reply(
        &mut stale,
        stun::transaction(&check).unwrap(),
        candidate(1).addr(),
        b.local.integrity(),
    );
    let second = a.refresh;
    a.consent(&mut check, second).unwrap();
    stun::reply(
        &mut fresh,
        stun::transaction(&check).unwrap(),
        candidate(1).addr(),
        b.local.integrity(),
    );
    a.receive(&fresh, candidate(2), second, &mut vec![]);
    a.receive(&stale, candidate(2), first + EXPIRY, &mut vec![]);
    assert_eq!(a.selected(first + EXPIRY), Some(candidate(2)));
    a.timeout(second + EXPIRY);
    assert!(a.closed());
}

#[test]
fn full_checklist_allows_rebinding_only_after_a_fresh_check() {
    let now = Instant::now();
    let (a, mut b) = pair(now);
    for i in 2..=16 {
        b.add(candidate(i), 1, now).unwrap();
    }
    b.pairs[0].consent = Some(now + EXPIRY);
    b.choose(0, now);
    b.admitted();
    let rebound = Allowed::check(([8, 8, 8, 1], 8000).into(), |_| true).unwrap();
    let (mut packet, mut out) = (vec![], vec![]);
    stun::request(
        &mut packet,
        [7; 12],
        &a.username,
        a.remote.integrity(),
        Some((true, 3)),
        true,
    );
    assert!(b.receive(&packet, rebound, now, &mut out));
    assert_eq!(b.pairs.len(), MAX_PAIRS);
    assert_eq!(b.selected(now), Some(candidate(1)));
    assert_eq!(b.check(&mut packet, now), Some(rebound));
    stun::reply(
        &mut out,
        stun::transaction(&packet).unwrap(),
        candidate(2).addr(),
        a.local.integrity(),
    );
    b.receive(&out, rebound, now, &mut packet);
    assert_eq!(b.selected(now), Some(rebound));
}

#[test]
fn late_success_does_not_change_an_in_flight_nomination() {
    let now = Instant::now();
    let (mut a, b) = pair(now);
    a.add(candidate(3), 1, now);
    let mut out = vec![];
    let mut reply = vec![];
    assert_eq!(a.check(&mut out, now), Some(candidate(2)));
    let late = stun::transaction(&out).unwrap();
    assert_eq!(a.check(&mut out, now + PACE), Some(candidate(3)));
    stun::reply(
        &mut reply,
        stun::transaction(&out).unwrap(),
        candidate(1).addr(),
        b.local.integrity(),
    );
    a.receive(&reply, candidate(3), now + PACE, &mut out);
    assert_eq!(a.check(&mut out, now + 2 * PACE), Some(candidate(3)));
    assert!(
        stun::authenticate(&out, &b.local.password)
            .unwrap()
            .nominate
    );
    let nominate = out.clone();
    stun::reply(&mut reply, late, candidate(1).addr(), b.local.integrity());
    a.receive(&reply, candidate(2), now + 3 * PACE, &mut out);
    let retry = a.deadline(now + 3 * PACE).unwrap();
    assert_eq!(a.check(&mut out, retry), Some(candidate(3)));
    assert_eq!(out, nominate);
}
#[test]
fn shared_pacer_gives_all_256_setups_three_turns_in_order() {
    let start = Instant::now();
    let pool = Budget::default();
    let sessions: [_; 8] = std::array::from_fn(|_| pool.session());
    let mut peers: Vec<_> = (0..256)
        .map(|id| {
            let mut peer = pair(start).0;
            peer.budget = sessions[id / 32].clone();
            for n in 3..=17 {
                peer.add(candidate(n), 1, start);
            }
            peer
        })
        .collect();
    let mut packet = Vec::new();
    // A stable polling order must not let the first session monopolise the clock.
    for slot in 0..768 {
        let now = start + Duration::from_millis(slot as u64 * 5);
        let mut sent = Vec::new();
        for (id, peer) in peers.iter_mut().enumerate() {
            if peer.deadline(now).is_some_and(|at| at <= now)
                && let Some(to) = peer.check(&mut packet, now)
            {
                sent.push((id, to));
                assert!(peer.deadline(now).unwrap() >= now + PACE);
            }
        }
        assert_eq!(sent, [(slot % 256, candidate(2 + (slot / 256) as u8))]);
    }
}

#[test]
fn new_pairs_precede_retries_and_unanswered_checks_stop() {
    let now = Instant::now();
    let (mut a, _) = pair(now);
    for i in 3..=17 {
        a.add(candidate(i), 1, now);
    }
    assert!(a.add(candidate(18), 1, now).is_none());
    let mut out = Vec::new();
    for i in 0..16 {
        let at = now + PACE * i;
        assert_eq!(a.check(&mut out, at), Some(candidate(i as u8 + 2)));
        assert_eq!(a.check(&mut out, at), None);
    }
    for _ in 0..96 {
        let at = a.deadline(now).unwrap();
        assert!(a.check(&mut out, at).is_some());
    }
    assert!(a.deadline(now).is_none());
}
