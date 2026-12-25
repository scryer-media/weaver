// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

impl Owners {
    /// An address this driver holds, woken for its next service pass.
    pub(in super::super) fn address(&mut self, owner: Owner) -> &mut Address {
        let entry = self.entries.get_mut(&owner).unwrap();
        entry.waker.wake_by_ref();
        entry.paths.address.as_mut().unwrap()
    }
}

// Owners waiting on peers grow the waiting tables and their charge; as
// the peers connect, both go back to idle.
#[test]
fn waiting_tables_are_charged_and_given_back() {
    let now = Instant::now();
    let budget = Budget::new(64).unwrap();
    let idle = budget.used(Class::Control);
    let mut owners = Owners::new(now);
    let peers: Vec<RouterHash> = (0..32).map(|n| RouterHash::new([n; 32])).collect();
    for n in 0..64 {
        let owner = Owner::Address(crate::DestHash::new([n; 32]));
        owners.insert(owner, Paths::new(None, now));
        let entry = owners.entries.get_mut(&owner).unwrap();
        for &peer in &peers {
            Owners::subscribe(
                &mut owners.waiting,
                &mut owners.pairs,
                &mut entry.waiting,
                owner,
                peer,
            );
        }
    }
    assert_eq!(owners.pairs, 64 * 32);
    owners.settle_waiting(&budget);
    let held = owners.waiting_bytes.bytes();
    assert!(held >= 64 * 32 * Owners::PAIR_BYTES);
    assert_eq!(budget.used(Class::Control), idle + held);
    for &peer in &peers {
        owners.connected(peer, now);
    }
    assert_eq!(owners.pairs, 0);
    assert_eq!(owners.waiting.capacity(), 0);
    assert!(owners.entries.values().all(|e| e.waiting.capacity() == 0));
    owners.settle_waiting(&budget);
    assert_eq!(owners.waiting_bytes.bytes(), 0);
    assert_eq!(budget.used(Class::Control), idle);
}

#[test]
fn wakes_coalesce_and_do_not_poll_unrelated_owners() {
    let now = Instant::now();
    let mut owners = Owners::new(now);
    for n in 0..64 {
        owners.insert(
            Owner::Address(crate::DestHash::new([n; 32])),
            Paths::new(None, now + Duration::from_secs(10)),
        );
    }
    owners.collect(now);
    assert_eq!(owners.turn.drain().collect::<Vec<_>>(), [Owner::Router]);
    let hot = Owner::Address(crate::DestHash::new([17; 32]));
    for _ in 0..1000 {
        owners.entries[&hot].waker.wake_by_ref();
    }
    owners.collect(now);
    assert_eq!(owners.turn.drain().collect::<Vec<_>>(), [hot]);
    assert_eq!(owners.deadline(), Some(now + Duration::from_secs(10)));
    assert!(
        owners
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}
