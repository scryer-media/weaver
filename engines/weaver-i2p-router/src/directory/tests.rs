// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_proto::record::LocalRouterInfo;

fn peer(seed: u8, ms: u64, caps: &[u8]) -> Verified {
    let wire = LocalRouterInfo {
        padding: &[20; 32],
        encryption_key: &[21; 32],
        addresses: &[],
        published_ms: ms,
        options: &[(b"caps", caps), (b"netId", b"77")],
    }
    .sign(&[seed; 32], &mut [0; ROUTER_INFO_MAX])
    .map(Bytes::copy_from_slice)
    .unwrap();
    Verified::parse(wire, ms).unwrap()
}

#[test]
fn signed_record_accepts_two_minutes_of_clock_skew_without_extending_maximum_age() {
    let record = peer(7, 300_000, b"Xf");
    let parse = |now| Verified::parse(record.wire().clone(), now);
    assert!(parse(180_000).is_ok());
    assert!(matches!(parse(179_999), Err(Error::Date)));
    assert!(parse(300_000 + MAX_AGE_SECS * 1000).is_ok());
    assert!(matches!(
        parse(300_001 + MAX_AGE_SECS * 1000),
        Err(Error::Date)
    ));
}

#[test]
fn replacement_and_eviction_keep_distance_index_and_delta_consistent() {
    let budget = Budget::new(64).unwrap();
    let mut dir = Directory(Records::new(budget.clone(), 2).unwrap());
    let a = peer(1, 1000, b"Xf");
    let b = peer(2, 2000, b"Xf");
    let (ah, bh) = (a.hash(), b.hash());
    dir.restore(a).unwrap();
    dir.restore(b).unwrap();
    assert!(dir.changes().is_empty());
    assert!(!dir.bootstrap(peer(2, 1000, b"R")).unwrap());
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(3), 2).unwrap().len(), 2);
    dir.direct(peer(1, 3000, b"R")).unwrap();
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(3), 2).unwrap(), [bh]);
    let c = peer(3, 4000, b"Xf");
    let ch = c.hash();
    dir.bootstrap(c).unwrap();
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(4), 2).unwrap(), [ch]);
    assert_eq!(dir.source(&ah), Some(Source::Direct));
    let delta = dir.changes();
    assert_eq!(delta.routers.len(), 2);
    assert_eq!(delta.routers_removed, [bh]);
    dir.saved();
    dir.expire(MAX_AGE_SECS * 1000 + 4000);
    assert_eq!(dir.changes().routers_removed, [ah]);
    assert!(dir.contains(&ch));
    drop(dir);
    assert_eq!(budget.used(Class::Directory), 0);
}
