// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};

pub(crate) const DEFAULT_ROUTERS: usize = 5_000;

impl AddressDirectory {
    pub(super) fn source(&self, hash: &RouterHash) -> Option<Source> {
        self.records.source(hash)
    }
    pub(super) fn expire_lookups(&mut self, now_ms: u64) {
        self.records.lookup.expire(now_ms);
    }
}

impl Directory {
    /// A directory for no route.
    pub(crate) fn new(budget: Budget) -> Result<Self> {
        Self::with_limit(budget, DEFAULT_ROUTERS)
    }
    pub(crate) fn with_limit(budget: Budget, limit: usize) -> Result<Self> {
        Ok(Self(Records::new(budget, limit, None, None)?))
    }
    pub(crate) fn routed(budget: Budget, caps: crate::Capabilities) -> Result<Self> {
        Self::for_route(budget, caps, DEFAULT_ROUTERS)
    }
    /// The records in memory. Evicted ones are not asked back.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Verified> {
        self.0
            .live
            .iter()
            .filter_map(|&s| self.0.columns.held(s).map(|h| &h.record))
    }
    pub(crate) fn source(&self, hash: &RouterHash) -> Option<Source> {
        self.0.source(hash)
    }
    /// Puts a hop-capable router in `tier` until its profile next changes.
    pub(crate) fn put_in_tier(&mut self, hash: &RouterHash, tier: Tier) {
        let slot = self.0.slots[hash];
        self.0.set_tier(slot, Some(tier));
    }
    /// The slots the columns hold room for.
    pub(crate) fn row_capacity(&self) -> usize {
        self.0.columns.hash.capacity()
    }
    pub(crate) fn slot_of(&self, hash: &RouterHash) -> Option<u32> {
        self.0.slots.get(hash).copied()
    }
    /// The bytes charged for rows past the reseed's.
    pub(crate) fn row_bytes(&self) -> usize {
        self.0.rows.as_ref().map_or(0, Charge::bytes)
    }
    /// The full records held in memory.
    pub(crate) fn cached(&self) -> usize {
        self.0.columns.cache.len()
    }
    /// The bytes charged for the full records held in memory, and the
    /// most held before evicting.
    pub(crate) fn cached_bytes(&self) -> (usize, usize) {
        (self.0.columns.cached_bytes, self.0.cache_bytes)
    }
    pub(crate) fn set_cache_limit(&mut self, limit: usize) {
        self.0.cache_limit = limit;
        self.0.evict();
    }
    pub(crate) fn silence_held(&self) -> (usize, usize) {
        self.0.silence.held()
    }
}

pub(super) fn peer(seed: u8, ms: u64, caps: &[u8]) -> Verified {
    signed(seed, ms, caps, &[])
}

fn signed(seed: u8, ms: u64, caps: &[u8], addresses: &[LocalAddress<'_>]) -> Verified {
    signed_at(seed, ms, ms, caps, addresses)
}

fn signed_at(
    seed: u8,
    ms: u64,
    now_ms: u64,
    caps: &[u8],
    addresses: &[LocalAddress<'_>],
) -> Verified {
    signed_version(seed, ms, now_ms, caps, b"0.9.71", addresses)
}

fn signed_version(
    seed: u8,
    ms: u64,
    now_ms: u64,
    caps: &[u8],
    version: &[u8],
    addresses: &[LocalAddress<'_>],
) -> Verified {
    let wire = LocalRouterInfo {
        padding: &[20; 32],
        encryption_key: &[21; 32],
        addresses,
        published_ms: ms,
        options: &[
            (b"caps", caps),
            (b"netId", b"77"),
            (b"router.version", version),
        ],
    }
    .sign(&[seed; 32], &mut [0; ROUTER_INFO_MAX])
    .map(Bytes::copy_from_slice)
    .unwrap();
    Verified::parse(wire, now_ms).unwrap()
}

/// A floodfill published on IPv4 over SSU2 only, so not dialable on a
/// TCP-only route.
fn ssu_floodfill(seed: u8, ms: u64) -> Verified {
    signed(seed, ms, b"Xf", &[ssu2(b"192.0.2.3", &[])])
}

fn ssu2<'a>(host: &'a [u8], extra: &[(&'a [u8], &'a [u8])]) -> LocalAddress<'a> {
    let mut options: Vec<(&[u8], &[u8])> = vec![(b"i", b"AAAA"), (b"s", b"AAAA"), (b"v", b"2")];
    if !host.is_empty() {
        options.extend([(b"host".as_slice(), host), (b"port", b"17321")]);
    }
    options.extend_from_slice(extra);
    options.sort();
    LocalAddress {
        cost: 5,
        transport: b"SSU2",
        options: options.leak(),
    }
}

pub(super) fn floodfill(seed: u8, ms: u64) -> Verified {
    floodfill_at(seed, ms, ms)
}

/// A dialable floodfill published at `ms` and verified at `now_ms`.
pub(crate) fn floodfill_at(seed: u8, ms: u64, now_ms: u64) -> Verified {
    use crate::tcp::record::I2P;
    use base64::Engine;

    let iv = I2P.encode([1; 16]);
    let key = I2P.encode([7; 32]);
    let addr = LocalAddress {
        cost: 3,
        transport: b"NTCP2",
        options: &[
            (b"host", b"192.0.2.1"),
            (b"i", iv.as_bytes()),
            (b"port", b"17321"),
            (b"s", key.as_bytes()),
            (b"v", b"2"),
        ],
    };
    signed_at(seed, ms, now_ms, b"Xf", &[addr])
}

pub(super) fn ipv4(generation: Generation) -> crate::Capabilities {
    crate::Capabilities {
        generation,
        route: Some(crate::RouteKey([1; 32])),
        ipv4: Some(crate::FamilyCaps {
            inbound: None,
            udp_payload_max: None,
            ..Default::default()
        }),
        ipv6: None,
    }
}

#[test]
fn admission_order_marks_what_was_present_when_a_test_began() {
    let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
    let before = peer(1, 300_000, b"X").hash();
    assert!(dir.direct(peer(1, 300_000, b"X")).unwrap());
    let since = dir.sequence();
    assert!(dir.admitted(&before).is_some_and(|at| at < since));
    // A record stored after the test began is not older than it.
    let stored = peer(2, 300_000, b"X").hash();
    assert!(dir.direct(peer(2, 300_000, b"X")).unwrap());
    assert!(dir.admitted(&stored).is_some_and(|at| at >= since));
    // A newer record of a router already present keeps its place.
    assert!(dir.direct(peer(1, 300_001, b"X")).unwrap());
    assert!(dir.admitted(&before).is_some_and(|at| at < since));
    assert_eq!(dir.admitted(&peer(3, 300_000, b"X").hash()), None);
}

#[test]
fn signed_record_accepts_two_minutes_of_clock_skew_without_extending_maximum_age() {
    let record = ssu_floodfill(7, 300_000);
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
fn a_floodfill_older_than_0_9_62_or_without_a_version_is_not_a_floodfill() {
    let at = |version: &[u8]| {
        signed_version(
            1,
            300_000,
            300_000,
            b"Xf",
            version,
            &[ssu2(b"192.0.2.3", &[])],
        )
    };
    for (version, floodfill) in [
        (b"0.9.71".as_slice(), true),
        (b"0.9.62", true),
        (b"0.10.0", true),
        (b"0.9.61", false),
        (b"0.9.61.9", false),
        (b"0.9", false),
        (b"", false),
    ] {
        assert_eq!(at(version).is_floodfill(), floodfill, "{version:?}");
    }
    let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
    dir.direct(at(b"0.9.61")).unwrap();
    assert!(
        dir.closest(&[1; 32], UnixSeconds(300), 8)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_peer_record_must_be_current_while_a_reseed_and_our_store_bring_back_old_ones() {
    let published = 300_000;
    let at = |seed, age_ms: u64| {
        let record = peer(seed, published, b"X");
        Verified::parse(record.wire().clone(), published + age_ms).unwrap()
    };
    let limit = NETWORK_AGE_SECS * 1000;
    let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
    assert!(dir.direct(at(1, limit)).unwrap());
    assert!(dir.bootstrap(at(2, limit)).unwrap());
    assert!(matches!(dir.direct(at(3, limit + 1)), Err(Error::Date)));
    assert!(dir.bootstrap(at(4, MAX_AGE_SECS * 1000)).unwrap());
    dir.restore(at(5, MAX_AGE_SECS * 1000)).unwrap();
    assert_eq!(dir.len(), 4);
    assert!(dir.contains(&peer(5, published, b"X").hash()));
}

#[test]
fn replacement_and_eviction_keep_distance_index_and_delta_consistent() {
    let budget = Budget::new(64).unwrap();
    let mut dir = Directory(Records::new(budget.clone(), 2, None, None).unwrap());
    let a = ssu_floodfill(1, 1000);
    let b = ssu_floodfill(2, 2000);
    let (ah, bh) = (a.hash(), b.hash());
    dir.restore(a).unwrap();
    dir.restore(b).unwrap();
    assert!(dir.changes().is_empty());
    assert!(!dir.bootstrap(peer(2, 1000, b"R")).unwrap());
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(3), 2).unwrap().len(), 2);
    dir.direct(peer(1, 3000, b"R")).unwrap();
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(3), 2).unwrap(), [bh]);
    let c = ssu_floodfill(3, 4000);
    let ch = c.hash();
    dir.bootstrap(c).unwrap();
    assert_eq!(dir.closest(&[1; 32], UnixSeconds(4), 2).unwrap(), [ch]);
    assert_eq!(dir.source(&ah), Some(Source::Direct));
    let delta = dir.changes();
    assert_eq!(delta.routers.len(), 2);
    assert_eq!(delta.routers_removed, [bh]);
    dir.changes();
    dir.saved();
    dir.expire(MAX_AGE_SECS * 1000 + 4000);
    assert_eq!(dir.changes().routers_removed, [ah]);
    assert!(dir.contains(&ch));
    drop(dir);
    assert_eq!(budget.used(Class::Directory), 0);
}

#[test]
fn first_reachable_seed_survives_newer_incompatible_rows_and_persists_at_capacity() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory(Records::new(budget, 3, Some(ipv4(Generation(1))), None).unwrap());
    let old = ssu_floodfill(1, 2000);
    let removed = old.hash();
    dir.restore(old).unwrap();
    dir.restore(ssu_floodfill(2, 3000)).unwrap();
    dir.restore(ssu_floodfill(3, 4000)).unwrap();
    assert!(!dir.has_direct_floodfill());
    let seed = floodfill(4, 1000);
    let key = seed.hash();
    assert!(dir.bootstrap(seed).unwrap());
    assert!(dir.has_direct_floodfill());
    let delta = dir.changes();
    assert_eq!(delta.routers_removed, [removed]);
    assert_eq!(delta.routers.len(), 1);
    assert_eq!(delta.routers[0].hash, key);
    dir.changes();
    dir.saved();
    assert!(dir.changes().is_empty());
    assert!(dir.bootstrap(ssu_floodfill(5, 5000)).unwrap());
    assert!(dir.contains(&key));
    assert_eq!(dir.len(), 3);
    assert!(!dir.changes().routers_removed.contains(&key));
    assert!(dir.direct(peer(4, 6000, b"R")).unwrap());
    assert!(!dir.has_direct_floodfill());
    assert_eq!(dir.source(&key), Some(Source::Direct));
}

#[test]
fn pinned_rows_behind_the_only_dialable_floodfill_survive_slot_rotation() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::routed(budget.clone(), ipv4(Generation(1))).unwrap();
    let seed = floodfill(1, 1000);
    let key = seed.hash();
    dir.bootstrap(seed).unwrap();
    for id in 2..=crate::driver::MIN_KNOWN {
        dir.direct(peer(id as u8, 3000, b"R")).unwrap();
    }
    dir.changes();
    dir.saved();
    let pinned = [80, 81].map(|id| {
        let row = peer(id, 2000, b"R");
        let hash = row.hash();
        dir.direct(row).unwrap();
        hash
    });
    dir.changes();
    let _wires = dir.checkpoint_wires();
    assert_eq!(_wires.len(), pinned.len());
    let class = Class::Directory;
    let free = budget.general_limit(class) - budget.used(class);
    let _held = budget.charge(class, free).unwrap();
    for id in 82..=84 {
        assert!(dir.direct(peer(id, 4000, b"R")).unwrap());
        assert!(dir.has_direct_floodfill() && dir.contains(&key));
        assert!(pinned.iter().all(|hash| dir.contains(hash)));
        assert_eq!(dir.len(), crate::driver::MIN_KNOWN + pinned.len());
    }
}

#[test]
fn exploration_falls_back_to_dialable_records_and_keeps_existing_links() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::routed(budget, ipv4(Generation(1))).unwrap();
    let target = [33; 32];
    let now = UnixSeconds(10);
    let mut seeds = HashMap::new();
    for seed in 1..=10 {
        let record = ssu_floodfill(seed, 1000);
        seeds.insert(record.hash(), seed);
        dir.direct(record).unwrap();
    }
    let all = dir.closest(&target, now, 10).unwrap();
    for &key in &all[8..] {
        dir.direct(floodfill(seeds[&key], 2000)).unwrap();
    }
    assert_eq!(dir.closest(&target, now, 10).unwrap(), all);
    assert_eq!(
        dir.exploration_peers(&target, now, 8, |_| false).unwrap(),
        all[8..]
    );
    assert_eq!(
        dir.exploration_peers(&target, now, 8, |h| *h == all[2])
            .unwrap(),
        [all[2]]
    );
    let hashes = &dir.0.columns.hash;
    let direct: Vec<_> = dir.0.floodfills[List::All as usize]
        .direct
        .iter()
        .map(|&s| hashes[s as usize])
        .collect();
    assert_eq!(direct.len(), 2);
    for &slot in &dir.0.floodfills[List::All as usize].any {
        let hash = &hashes[slot as usize];
        assert_eq!(dir.0.direct_floodfill(hash), direct.contains(hash));
    }
    assert!(dir.0.remove(direct[0]));
    assert!(dir.has_direct_floodfill());
    assert!(dir.0.remove(direct[1]));
    assert!(!dir.has_direct_floodfill());
}

fn assert_current_index(dir: &Directory) {
    let records = &dir.0;
    let current = &records.floodfills[List::Current as usize];
    let columns = &records.columns;
    for &slot in &current.any {
        let hash = &columns.hash[slot as usize];
        assert_eq!(records.slots[hash], slot);
        assert!(columns.has(slot, CURRENT) && columns.record(slot).floodfill);
        assert_eq!(
            records.direct_floodfill(hash),
            current.direct.contains(&slot)
        );
    }
    // Each list is in hash order.
    for list in [&current.any, &current.direct] {
        assert!(list.is_sorted_by_key(|&s| columns.hash[s as usize]));
    }
    let floodfills = records
        .live
        .iter()
        .filter(|&&slot| columns.has(slot, CURRENT) && columns.record(slot).floodfill)
        .count();
    assert_eq!(floodfills, current.any.len());
    let current = records
        .live
        .iter()
        .filter(|&&slot| columns.has(slot, CURRENT))
        .count();
    assert_eq!(current, records.current.len());
}

#[test]
fn old_records_stay_usable_while_lookups_lead_with_current_ones_and_only_those_count() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::routed(budget, ipv4(Generation(1))).unwrap();
    let hour = 3_600_000;
    let now_ms = 40 * 24 * hour;
    let now = UnixSeconds(now_ms / 1000);
    let target = [33; 32];
    // A reseed of twenty-day-old records, and three current ones.
    for seed in 1..=8 {
        dir.bootstrap(floodfill_at(seed, now_ms - 20 * 24 * hour, now_ms))
            .unwrap();
    }
    let current: Vec<_> = (100..=102)
        .map(|seed| {
            let record = floodfill_at(seed, now_ms - hour, now_ms);
            let hash = record.hash();
            dir.bootstrap(record).unwrap();
            hash
        })
        .collect();
    assert_eq!((dir.len(), dir.current()), (11, 3));
    assert!(dir.has_direct_floodfill() && dir.has_current_direct_floodfill());
    assert_current_index(&dir);
    let hashes: Vec<_> = dir.iter().map(Verified::hash).collect();
    let nearest = routing::closest(&target, now.0, &hashes, 3).unwrap();
    // The nearest three of all eleven include an old record, so the
    // order below is the preference, not the distance.
    assert!(nearest.iter().any(|hash| !current.contains(hash)));

    let first = dir.closest(&target, now, 3).unwrap();
    assert_eq!(
        first,
        routing::closest(&target, now.0, &current, 3).unwrap()
    );
    let six = dir.closest(&target, now, 6).unwrap();
    assert_eq!(six[..3], first[..]);
    let old: Vec<_> = hashes
        .iter()
        .copied()
        .filter(|hash| !current.contains(hash))
        .collect();
    assert_eq!(
        six[3..],
        routing::closest(&target, now.0, &old, 3).unwrap()[..]
    );
    assert_eq!(
        dir.exploration_peers(&target, now, 3, |_| false).unwrap(),
        first
    );

    // A day later the three are old too: every record still answers a
    // lookup, by distance alone, and none counts as current.
    dir.age(now_ms + 27 * hour);
    assert_eq!((dir.len(), dir.current()), (11, 0));
    assert!(dir.has_direct_floodfill() && !dir.has_current_direct_floodfill());
    assert_current_index(&dir);
    let later = UnixSeconds(now.0 + 27 * 3600);
    let all = routing::closest(&target, later.0, &hashes, 6).unwrap();
    assert_eq!(dir.closest(&target, later, 6).unwrap(), all);

    // A newer record of an old router is current again.
    dir.bootstrap(floodfill_at(1, now_ms + 26 * hour, now_ms + 27 * hour))
        .unwrap();
    assert_eq!(dir.current(), 1);
    assert_current_index(&dir);
    let fresh = dir.0.columns.hash[*dir.0.floodfills[List::Current as usize]
        .any
        .first()
        .unwrap() as usize];
    assert!(dir.0.remove(fresh));
    assert_eq!(dir.current(), 0);
    assert_current_index(&dir);
}

#[test]
fn a_floodfill_publishes_ipv4_or_is_introduced_on_ipv4_and_publishes_ipv6() {
    let at = |addresses: &[LocalAddress<'_>], caps: &[u8]| {
        signed(1, 300_000, caps, addresses).is_floodfill()
    };
    let introduced = [(b"caps".as_slice(), b"4".as_slice()), (b"ih0", b"AAAA")];
    let v4 = || ssu2(b"192.0.2.3", &[]);
    let v6 = || ssu2(b"2001:db8::3", &[]);
    let via = || ssu2(b"", &introduced);
    assert!(at(&[v4()], b"Xf"));
    assert!(floodfill(2, 300_000).is_floodfill());
    assert!(at(&[via(), v6()], b"Xf"));
    assert!(!at(&[v6()], b"Xf"));
    assert!(!at(&[via()], b"Xf"));
    assert!(!at(&[], b"Xf"));
    // Unreachable or hidden: no address counts as published.
    assert!(!at(&[v4()], b"XfU"));
    assert!(!at(&[v4()], b"XfH"));
    // An SSU2 address without its intro key is not one i2pd reads.
    let keyless = LocalAddress {
        cost: 5,
        transport: b"SSU2",
        options: &[
            (b"host", b"192.0.2.3"),
            (b"port", b"17321"),
            (b"s", b"AAAA"),
            (b"v", b"2"),
        ],
    };
    assert!(!at(&[keyless], b"Xf"));
}

#[test]
fn the_selection_window_narrows_with_size_after_an_hour_and_keeps_90_routers_and_5_floodfills() {
    let mut dir = Directory::new(Budget::configured(64).unwrap()).unwrap();
    let hour = 3_600_000;
    let minute = 60_000;
    let start = 40 * 24 * hour;
    // 130 routers: 85 published two hours before the start, 45 from twenty
    // hours before, a minute apart. The last six are floodfills.
    let mut floodfills = Vec::new();
    for seed in 0..130u8 {
        let ms = if seed < 85 {
            start - 2 * hour
        } else {
            start - 20 * hour - u64::from(seed - 85) * minute
        };
        let record = if seed >= 124 {
            floodfill_at(seed, ms, start)
        } else {
            signed(seed, ms, b"XR", &[])
        };
        if seed >= 124 {
            floodfills.push(record.hash());
        }
        assert!(dir.direct(record).unwrap());
    }
    // Within the first hour the window is NETWORK_AGE_SECS.
    dir.age(start);
    assert_eq!(dir.hop_cutoff(), start - NETWORK_AGE_SECS * 1000);
    assert_eq!(dir.0.window.floodfills_ms, start - NETWORK_AGE_SECS * 1000);
    // Past an hour it narrows to 1.5 h + 25.5 h x 90 / 130, about 19 h,
    // but stops at the 90th newest router and the 5th newest floodfill.
    let now = start + hour + 1000;
    dir.age(now);
    let span = (WINDOW_MIN_SECS + (NETWORK_AGE_SECS - WINDOW_MIN_SECS) * 90 / 130) * 1000;
    assert!(now - span > start - 20 * hour);
    assert_eq!(dir.hop_cutoff(), start - 20 * hour - 4 * minute);
    assert_eq!(dir.0.window.floodfills_ms, start - 20 * hour - 43 * minute);
    // Lookups lead with the five floodfills in the window; the sixth, still
    // current, fills only what they cannot.
    let five = dir.closest(&[7; 32], UnixSeconds(now / 1000), 5).unwrap();
    assert_eq!(five.len(), 5);
    assert!(!five.contains(&floodfills[5]));
    let six = dir.closest(&[7; 32], UnixSeconds(now / 1000), 6).unwrap();
    assert_eq!(six[..5], five[..]);
    assert_eq!(six[5], floodfills[5]);
    // Not again within the minute.
    dir.age(now + 59_000);
    assert_eq!(dir.hop_cutoff(), start - 20 * hour - 4 * minute);
}

#[test]
fn a_checkpoint_takes_a_bounded_share_and_the_rest_waits_for_the_next() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::routed(budget, ipv4(Generation(1))).unwrap();
    dir.0.checkpoint = 2;
    let hashes: Vec<_> = (1..=5u8)
        .map(|id| {
            let row = peer(id, 3000, b"R");
            let hash = row.hash();
            dir.direct(row).unwrap();
            hash
        })
        .collect();
    let mut written = Vec::new();
    for want in [2, 2, 1] {
        assert_eq!(dir.change_counts().0, want);
        let delta = dir.changes();
        assert_eq!(delta.routers.len(), want);
        written.extend(delta.routers.iter().map(|r| r.hash));
        dir.saved();
    }
    assert_eq!(dir.change_counts(), (0, 0));
    written.sort();
    let mut all = hashes.clone();
    all.sort();
    assert_eq!(written, all);
    // Written routers owe a tombstone when they leave; the tombstones are
    // taken in bounded shares too.
    for hash in &hashes {
        assert!(dir.0.remove(*hash));
    }
    let mut tombstones = 0;
    while dir.change_counts().1 > 0 {
        tombstones += dir.changes().routers_removed.len();
        dir.saved();
    }
    assert_eq!(tombstones, hashes.len());
}

#[test]
fn a_removed_router_frees_its_slot_for_the_next_and_the_draw_stays_dense() {
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::routed(budget, ipv4(Generation(1))).unwrap();
    let hashes: Vec<_> = (1..=4u8)
        .map(|id| {
            let row = peer(id, 3000, b"R");
            let hash = row.hash();
            dir.direct(row).unwrap();
            hash
        })
        .collect();
    assert!(dir.0.remove(hashes[1]));
    assert_eq!(dir.0.columns.free.len(), 1);
    dir.direct(peer(9, 3000, b"R")).unwrap();
    // The freed slot was taken again: the columns did not grow.
    assert_eq!(dir.0.columns.hash.len(), 4);
    assert!(!dir.0.columns.has_free());
    assert_eq!(dir.len(), 4);
    let drawn: HashSet<_> = (dir.0.live.iter())
        .map(|&s| dir.at_slot(s).unwrap().hash())
        .collect();
    let listed: HashSet<_> = dir.iter().map(Verified::hash).collect();
    assert_eq!(drawn, listed);
    assert!(!drawn.contains(&hashes[1]));
    for (i, &slot) in dir.0.live.iter().enumerate() {
        assert_eq!(dir.0.columns.position[slot as usize] as usize, i);
    }
}

#[test]
fn records_past_the_cache_leave_memory_once_stored_and_come_back_to_the_same_slot() {
    // No reseed slots: a slot-backed record costs nothing to keep.
    let budget = Budget::configured(64).unwrap();
    let mut dir = Directory::new(budget).unwrap();
    dir.set_cache_limit(2);
    let ids = [1u8, 2, 3, 4];
    let hashes = ids.map(|id| {
        let row = peer(id, 3000, b"R");
        let hash = row.hash();
        dir.direct(row).unwrap();
        hash
    });
    // The store does not hold them yet, so all stay.
    assert_eq!(dir.cached(), 4);
    dir.changes();
    dir.saved();
    assert_eq!(dir.cached(), 2);
    let evicted: Vec<_> = (0..ids.len())
        .filter(|&i| dir.get(&hashes[i]).is_none())
        .collect();
    assert_eq!(evicted.len(), 2);
    assert!(evicted.iter().all(|&i| dir.contains(&hashes[i])));
    assert_eq!(dir.len(), 4);
    let wanted = dir.take_wanted(16);
    assert_eq!(
        wanted.iter().map(|w| w.1).collect::<Vec<_>>(),
        evicted.iter().map(|&i| hashes[i]).collect::<Vec<_>>()
    );
    assert!(dir.take_wanted(16).is_empty());
    // A slot that changed hands takes nothing back.
    let (gone, kept) = (evicted[0], evicted[1]);
    assert!(dir.0.remove(hashes[gone]));
    dir.direct(peer(9, 3000, b"R")).unwrap();
    dir.loaded(wanted[0].0, peer(ids[gone], 3000, b"R"));
    assert!(!dir.contains(&hashes[gone]));
    // An older version of the same router is not taken either.
    dir.loaded(wanted[1].0, peer(ids[kept], 2000, b"R"));
    assert!(dir.get(&hashes[kept]).is_none());
    dir.take_wanted(16);
    dir.loaded(wanted[1].0, peer(ids[kept], 3000, b"R"));
    assert!(dir.get(&hashes[kept]).is_some());
    assert_eq!(dir.cached(), 2);
    assert!(dir.take_wanted(16).is_empty());
}

#[test]
fn a_profile_follows_its_router_to_a_newer_record_and_leaves_with_it() {
    use crate::recovery::UNIT;
    let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
    let first = peer(1, 3000, b"R");
    let hash = first.hash();
    dir.direct(first).unwrap();
    dir.direct(peer(2, 3000, b"R")).unwrap();
    let now = UnixSeconds(3);
    let at = Instant::now();
    dir.observe(&hash, now, Outcome::Refused);
    assert!(dir.decline(&hash, at, Decline::Bandwidth));
    let mut delta = Delta::default();
    dir.profile_changes(&mut delta);
    assert_eq!(delta.history.len(), 1);
    dir.profiles_saved();
    // A newer record of the same router keeps its profile and its leave.
    assert!(dir.direct(peer(1, 4000, b"R")).unwrap());
    assert_eq!(dir.profile(&hash, now).unwrap().failures, UNIT);
    assert!(dir.standing(&hash, now, at).declined);
    assert_eq!(dir.profile_counts(), (0, 0));
    // A router the directory does not hold gets no profile.
    let stranger = RouterHash::new([7; 32]);
    dir.observe(&stranger, now, Outcome::Built { ms: 1 });
    assert_eq!(dir.profile(&stranger, now), None);
    // Removing the router deletes its stored profile and ends its leave.
    assert!(dir.0.remove(hash));
    assert_eq!(dir.profile_counts(), (0, 1));
    assert_eq!(dir.on_leave(), 0);
}

#[test]
fn hop_capable_routers_are_sorted_into_tiers_by_their_profiles() {
    let mut dir = Directory::new(Budget::new(64).unwrap()).unwrap();
    let hashes: Vec<_> = (1..=64u8)
        .map(|seed| {
            let row = peer(seed, 3000, b"R");
            let hash = row.hash();
            dir.direct(row).unwrap();
            hash
        })
        .collect();
    // Not a hop: no tier at all.
    let hidden = peer(65, 3000, b"HR");
    let hidden_hash = hidden.hash();
    dir.direct(hidden).unwrap();
    let now = UnixSeconds(3);
    let built = |ms| Outcome::Built { ms };
    for (i, hash) in hashes.iter().enumerate() {
        let outcomes: &[Outcome] = match i {
            0..8 => &[built(10)],
            8..40 => &[built(500), built(500), built(500)],
            40..48 => &[built(700), Outcome::Refused],
            48..56 => &[Outcome::Refused],
            _ => &[],
        };
        for &outcome in outcomes {
            dir.observe(hash, now, outcome);
        }
    }
    let members = |dir: &Directory, tier| -> HashSet<RouterHash> {
        dir.tier(tier)
            .iter()
            .map(|s| dir.0.columns.hash[s as usize])
            .collect()
    };
    let set = |range: std::ops::Range<usize>| -> HashSet<RouterHash> {
        hashes[range].iter().copied().collect()
    };
    // Before the thresholds are worked out, only failing stands apart.
    assert_eq!(members(&dir, Tier::Failing), set(48..56));
    assert!(members(&dir, Tier::Fast).is_empty());
    dir.0.window = Window::default();
    dir.age(3000);
    // 48 routers are not failing: the fastest eighth is fast, and the
    // rest at or above the median agreement rate are good.
    assert_eq!(members(&dir, Tier::Fast), set(0..8));
    assert_eq!(members(&dir, Tier::Good), set(8..40));
    let unknown: HashSet<_> = set(40..48).union(&set(56..64)).copied().collect();
    assert_eq!(members(&dir, Tier::Unknown), unknown);
    assert_eq!(members(&dir, Tier::Failing), set(48..56));
    let tiers = [Tier::Fast, Tier::Good, Tier::Unknown, Tier::Failing];
    assert!(
        tiers
            .iter()
            .all(|&t| !members(&dir, t).contains(&hidden_hash))
    );
    // A profile that ages out leaves its router unknown at the next pass.
    // Profiles are kept 36 hours after their last use.
    let later = (36 * 3600 + 4) * 1000;
    dir.0.window = Window::default();
    dir.age(later);
    assert_eq!(members(&dir, Tier::Unknown).len(), 64);
    // A removed router leaves its tier.
    assert!(dir.0.remove(hashes[0]));
    assert_eq!(dir.tier(Tier::Unknown).len(), 63);
}

#[test]
fn the_default_routers_and_a_full_record_cache_fit_the_directory_class() {
    for (mib, routers) in [(64, 17_000), (128, 32_000)] {
        let budget = Budget::configured(mib).unwrap();
        let general = budget.general_limit(Class::Directory);
        assert_eq!(routers_for(&budget, None), Some(routers), "{mib} MiB");
        let dir = Directory::for_route(budget.clone(), ipv4(Generation(1)), routers).unwrap();
        let (_, cache) = dir.cached_bytes();
        // Rows, the reseed's rows at their largest, and the cache at its
        // bound fit the class's general bytes; the cache has at least half.
        assert!(routers * ROW_BYTES + RESEED_BYTES + cache <= general);
        assert!(cache + RESEED_BYTES >= general / 2);
        // An explicit count is refused once its rows leave the reseed no
        // room, and the largest that fits gives the cache what remains.
        let most = (general - RESEED_BYTES) / ROW_BYTES;
        assert_eq!(routers_for(&budget, Some(most as u32)), Some(most));
        assert_eq!(routers_for(&budget, Some(most as u32 + 1)), None);
        drop(dir);
        let dir = Directory::for_route(budget, ipv4(Generation(1)), most).unwrap();
        assert!(dir.cached_bytes().1 < ROUTER_INFO_MAX + 32);
    }
}

#[test]
fn recovery_control_charge_for_the_routers_fits_the_control_class() {
    use crate::recovery::control_bytes;
    for mib in [64, 128] {
        let budget = Budget::configured(mib).unwrap();
        let control = budget.general_limit(Class::Control);
        let routers = routers_for(&budget, None).unwrap();
        assert!(control_bytes(routers) <= control, "{mib} MiB");
    }
    // 250,000 routers' control charge alone is past the class at the
    // smallest ceiling, so the explicit count is refused whatever its rows
    // need.
    let budget = Budget::configured(64).unwrap();
    assert!(control_bytes(MAX_ROUTERS as usize) > budget.general_limit(Class::Control));
    assert_eq!(routers_for(&budget, Some(MAX_ROUTERS)), None);
    // A budget whose control class holds it accepts 250,000.
    let budget = Budget::configured(1024).unwrap();
    assert!(control_bytes(MAX_ROUTERS as usize) <= budget.general_limit(Class::Control));
    assert_eq!(
        routers_for(&budget, Some(MAX_ROUTERS)),
        Some(MAX_ROUTERS as usize)
    );
}

#[test]
fn a_cache_of_maximum_size_records_stays_within_its_bytes() {
    let value = [b'v'; 250];
    let names: Vec<[u8; 2]> = (0..10u8).map(|i| [b'o', b'a' + i]).collect();
    // Keys in order: the padding options sort between netId and the
    // version.
    let mut options: Vec<(&[u8], &[u8])> = vec![(b"caps", b"XR"), (b"netId", b"77")];
    options.extend(names.iter().map(|n| (n.as_slice(), value.as_slice())));
    options.push((b"router.version", b"0.9.71"));
    let wire = LocalRouterInfo {
        padding: &[20; 32],
        encryption_key: &[21; 32],
        addresses: &[],
        published_ms: 3_000,
        options: &options,
    }
    .sign(&[9; 32], &mut [0; ROUTER_INFO_MAX])
    .map(Bytes::copy_from_slice)
    .unwrap();
    let template = Verified::parse(wire, 3_000).unwrap();
    assert!(template.wire().len() > ROUTER_INFO_MAX - 400);
    let budget = Budget::new(64).unwrap();
    let mut dir = Directory::with_limit(budget, 4_000).unwrap();
    let (_, bound) = dir.cached_bytes();
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(3);
    for i in 0..4_000u64 {
        let mut hash = [0; 32];
        crate::Env::fill(&mut env, &mut hash);
        let mut record = template.for_dial();
        record.hash = RouterHash::new(hash);
        record.published_ms = 3_000 - i % 1_000;
        dir.restore(record).unwrap();
        assert!(dir.cached_bytes().0 <= bound);
    }
    assert_eq!(dir.len(), 4_000);
    assert!(dir.cached() < 4_000 && dir.cached() * (template.wire().len() + 32) <= bound);
}

// An idle directory holds the reseed's rows whatever the ceiling; rows past
// them are charged in steps as routers arrive, and stay at the most held.
#[test]
fn rows_are_charged_as_routers_arrive_not_for_the_ceiling() {
    const GEN: Generation = Generation(7);
    let idle = |mib| {
        let budget = Budget::configured(mib).unwrap();
        let dir = Directory::routed(budget.clone(), ipv4(GEN)).unwrap();
        (budget.used(Class::Directory), dir)
    };
    let (small, _) = idle(64);
    let (large, _) = idle(512);
    let reserved = crate::driver::MIN_KNOWN * (ROUTER_INFO_MAX + 32 + ROW_BYTES);
    assert_eq!(small, reserved);
    assert_eq!(large, reserved);
    let budget = Budget::configured(512).unwrap();
    let mut dir = Directory::routed(budget.clone(), ipv4(GEN)).unwrap();
    for seed in 0..=crate::driver::MIN_KNOWN as u8 {
        assert!(dir.bootstrap(floodfill(seed, 1000)).unwrap());
    }
    assert_eq!(
        dir.row_bytes(),
        (ROW_STEP - crate::driver::MIN_KNOWN) * ROW_BYTES
    );
}

// A router signed under a key drawn from `n`, published at `ms`.
fn numbered(n: u16, ms: u64) -> Verified {
    let mut key = [9; 32];
    key[..2].copy_from_slice(&n.to_be_bytes());
    let wire = LocalRouterInfo {
        padding: &[20; 32],
        encryption_key: &[21; 32],
        addresses: &[],
        published_ms: ms,
        options: &[
            (b"caps", b"XR"),
            (b"netId", b"77"),
            (b"router.version", b"0.9.71"),
        ],
    }
    .sign(&key, &mut [0; ROUTER_INFO_MAX])
    .map(Bytes::copy_from_slice)
    .unwrap();
    Verified::parse(wire, ms).unwrap()
}

const OLD_MS: u64 = 1_000_000_000_000;
const NEW_MS: u64 = OLD_MS + (MAX_AGE_SECS + 86400) * 1000;

// Fills a router's directory with `old` routers published long ago and
// `new` recent ones, the old in the lower slots when `old_first`.
fn filled(old: u16, new: u16, old_first: bool) -> (Budget, Directory, Vec<RouterHash>) {
    let budget = Budget::configured(512).unwrap();
    let mut dir = Directory::routed(budget.clone(), ipv4(Generation(7))).unwrap();
    let (mut kept, add) = (Vec::new(), |dir: &mut Directory, n, ms| {
        let record = numbered(n, ms);
        let hash = record.hash();
        assert!(dir.bootstrap(record).unwrap());
        hash
    });
    let olds = 0..old;
    let news = old..old + new;
    if old_first {
        olds.for_each(|n| _ = add(&mut dir, n, OLD_MS));
        news.for_each(|n| kept.push(add(&mut dir, n, NEW_MS)));
    } else {
        news.for_each(|n| kept.push(add(&mut dir, n, NEW_MS)));
        olds.for_each(|n| _ = add(&mut dir, n, OLD_MS));
    }
    (budget, dir, kept)
}

#[test]
fn rows_left_free_at_the_top_are_given_back_and_survivors_resolve() {
    let (budget, mut dir, kept) = filled(1700, 500, false);
    let full = dir.row_bytes();
    assert_eq!(full, (2560 - crate::driver::MIN_KNOWN) * ROW_BYTES);
    let now = UnixSeconds(NEW_MS / 1000);
    dir.observe(&kept[499], now, Outcome::Built { ms: 10 });
    // The profile is charged as it is made, and stays.
    let control = budget.used(Class::Control);
    dir.expire(NEW_MS + 1);
    assert_eq!(dir.len(), 500);
    assert_eq!(
        dir.row_bytes(),
        (512 - crate::driver::MIN_KNOWN) * ROW_BYTES
    );
    assert!(dir.row_capacity() < 1000);
    assert_eq!(
        control - budget.used(Class::Control),
        (2560 - 512) * crate::recovery::ROUTER_BYTES
    );
    assert!(kept.iter().all(|hash| dir.get(hash).is_some()));
    assert!(dir.profile(&kept[499], now).is_some());
    // The range grows again from the top, and the new router resolves.
    let record = numbered(9000, NEW_MS);
    let hash = record.hash();
    assert!(dir.bootstrap(record).unwrap());
    assert_eq!(dir.slot_of(&hash), Some(500));
    assert!(dir.get(&hash).is_some());
}

#[test]
fn live_slots_high_in_the_range_keep_it_and_free_slots_are_reused_lowest_first() {
    let (_budget, mut dir, kept) = filled(1700, 500, true);
    let (full, capacity) = (dir.row_bytes(), dir.row_capacity());
    dir.expire(NEW_MS + 1);
    assert_eq!(dir.len(), 500);
    assert_eq!(dir.row_bytes(), full);
    assert_eq!(dir.row_capacity(), capacity);
    assert!(kept.iter().all(|hash| dir.get(hash).is_some()));
    for (slot, n) in (9000..9010).enumerate() {
        let record = numbered(n, NEW_MS);
        let hash = record.hash();
        assert!(dir.bootstrap(record).unwrap());
        assert_eq!(dir.slot_of(&hash), Some(slot as u32));
        assert!(dir.get(&hash).is_some());
    }
    assert!(kept.iter().all(|hash| dir.get(hash).is_some()));
    assert_eq!(dir.row_bytes(), full);
}
