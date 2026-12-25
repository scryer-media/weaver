// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// Both i2pd c7c422c (CreateRoutingKey, XORMetric, fixed time fed to
// GetDateString) and Java I2P cfd74d9 (RouterKeyGenerator.getRoutingKey
// with a timestamp, XORComparator) returned these hashes and rankings.
#[test]
fn both_reference_routers_at_the_end_of_leap_day_utc() {
    let target = std::array::from_fn(|i| i as u8);
    let peers: [RouterHash; 32] = std::array::from_fn(|i| RouterHash::new([8 * i as u8; 32]));
    for (seconds, key, order) in [
        (
            1_709_251_199,
            "162075edda242b590660505bafa36fccaae72133d1a36e163d964e785e651469",
            [16, 24, 0, 8, 48, 56, 32, 40],
        ),
        (
            1_709_251_200,
            "609d8a34ded526b7dba59a9a92795147ee2a01426ec851a9641f656ad533f50f",
            [96, 104, 112, 120, 64, 72, 80, 88],
        ),
    ] {
        assert_eq!(hex::encode(routing_key(&target, seconds).unwrap()), key);
        assert_eq!(
            closest(&target, seconds, &peers, order.len()).unwrap(),
            order.map(|byte| RouterHash::new([byte; 32])),
        );
    }
}

#[test]
fn calendar_boundaries_and_century_leap_rules() {
    for (seconds, expected) in [
        (0, b"19700101"),
        (951_782_400, b"20000229"),
        (4_107_542_399, b"21000228"),
        (4_107_542_400, b"21000301"),
        (13_574_563_200, b"24000229"),
        (253_402_300_799, b"99991231"),
    ] {
        assert_eq!(&utc_date(seconds).unwrap(), expected);
    }
    for invalid in [253_402_300_800, u64::MAX] {
        assert_eq!(utc_date(invalid), Err(Error::DateOutOfRange));
    }
}

#[test]
fn full_directory_matches_full_distance_sort_even_on_last_bit_ties() {
    let target = [9; 32];
    let key = routing_key(&target, 0).unwrap();
    let mut peers: Vec<_> = (0..MAX_PEERS - 3)
        .map(|i| {
            let hash = digest(&SHA256, &(i as u32).to_be_bytes());
            RouterHash::new(hash.as_ref().try_into().unwrap())
        })
        .collect();
    let mut almost = key;
    almost[31] ^= 1;
    peers.push(RouterHash::new(almost));
    peers.push(RouterHash::new(key));
    peers.push(RouterHash::new(key));

    let mut reference = peers.clone();
    reference.sort_unstable_by_key(|peer| {
        std::array::from_fn::<_, 32, _>(|i| key[i] ^ peer.as_bytes()[i])
    });
    reference.dedup();
    for n in 0..=MAX_RESULTS {
        assert_eq!(closest(&target, 0, &peers, n).unwrap(), reference[..n]);
    }
    assert_eq!(
        closest(&target, 0, &peers[MAX_PEERS - 3..], MAX_RESULTS).unwrap(),
        reference[..2],
    );
}

#[test]
fn limits_are_checked_even_when_there_is_no_work() {
    let peers = vec![RouterHash::new([0; 32]); MAX_PEERS + 1];
    assert_eq!(closest(&[0; 32], 0, &peers, 0), Err(Error::TooManyPeers));
    assert_eq!(
        closest(&[0; 32], 0, &[], usize::MAX),
        Err(Error::TooManyResults)
    );
    assert!(closest(&[0; 32], 0, &[], 1).unwrap().is_empty());
}
