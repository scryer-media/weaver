// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The driver alone polls address pumps. Each pump has a keyed waker.
use super::*;
use crate::budget::{Budget, Shrink, Storage, table_bytes};
use futures::task::AtomicWaker;
use std::{
    collections::{BTreeSet, HashSet},
    sync::Mutex,
    task::{Context, Poll, Wake, Waker},
};

#[derive(Default)]
struct Ready {
    keys: Mutex<HashSet<Owner>>,
    driver: AtomicWaker,
}

struct Signal(Owner, Arc<Ready>);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if self.1.keys.lock().unwrap().insert(self.0) {
            self.1.driver.wake()
        }
    }
}

struct Entry {
    paths: Paths,
    waker: Waker,
    deadline: Instant,
    waiting: HashSet<RouterHash>,
}

#[derive(Default)]
pub(super) struct Owners {
    entries: HashMap<Owner, Entry>,
    deadlines: BTreeSet<(Instant, Owner)>,
    waiting: HashMap<RouterHash, HashSet<Owner>>,
    // Owner and peer pairs in `waiting`, each also in its owner's entry.
    pairs: usize,
    // The Control bytes the waiting tables hold, settled each pass.
    waiting_bytes: Storage,
    ready: Arc<Ready>,
    turn: HashSet<Owner>,
    changed: HashSet<Owner>,
    published: HashSet<Owner>,
}

impl Owners {
    pub fn new(now: Instant) -> Self {
        let mut this = Self::default();
        this.insert(Owner::Router, Paths::new(None, now));
        this
    }
    pub fn insert(&mut self, owner: Owner, paths: Paths) {
        let deadline = paths.deadline();
        let waker = Waker::from(Arc::new(Signal(owner, self.ready.clone())));
        self.entries.insert(
            owner,
            Entry {
                paths,
                waker,
                deadline,
                waiting: HashSet::new(),
            },
        );
        self.deadlines.insert((deadline, owner));
    }
    /// Hold a newly opened address, and count it.
    pub fn open(&mut self, addr: Address, now: Instant, events: &mut AddressEvents) {
        self.insert(addr.owner(), Paths::new(Some(addr), now));
        events.created += 1;
    }
    /// An address this driver holds, woken for its next service pass.
    #[cfg(test)]
    pub fn address(&mut self, owner: Owner) -> &mut Address {
        let entry = self.entries.get_mut(&owner).unwrap();
        entry.waker.wake_by_ref();
        entry.paths.address.as_mut().unwrap()
    }
    pub fn changed(&mut self, owner: Owner) {
        if self.entries.contains_key(&owner) {
            self.changed.insert(owner);
        }
    }
    pub fn get(&self, owner: &Owner) -> Option<&Paths> {
        self.entries.get(owner).map(|e| &e.paths)
    }
    pub fn get_mut(&mut self, owner: &Owner) -> Option<&mut Paths> {
        let entry = self.entries.get_mut(owner)?;
        self.turn.insert(*owner);
        Some(&mut entry.paths)
    }
    pub fn connected(&mut self, peer: RouterHash, now: Instant) {
        if let Some(group) = self.waiting.remove(&peer) {
            self.pairs -= group.len();
            self.waiting.shrink();
            for owner in group {
                if let Some(entry) = self.entries.get_mut(&owner) {
                    entry.waiting.remove(&peer);
                    entry.waiting.shrink();
                }
                if let Some(paths) = self.get_mut(&owner) {
                    paths.wake(peer, now)
                }
            }
        }
    }
    // What a waiting pair holds in both tables, with room for spare
    // buckets up to the quarter the tables shrink at.
    const PAIR_BYTES: usize =
        4 * (size_of::<Owner>() + size_of::<RouterHash>() + 2) + 4 * size_of::<HashSet<Owner>>();
    /// Charge what the waiting tables hold. A pass never waits for want of
    /// bytes: a refused charge stays as it was until the next pass.
    fn settle_waiting(&mut self, budget: &Budget) {
        let want = table_bytes::<(RouterHash, HashSet<Owner>)>(self.waiting.capacity())
            + self.pairs * Self::PAIR_BYTES;
        let _ = self.waiting_bytes.settle(budget, Class::Control, want);
    }
    fn subscribe(
        waiting: &mut HashMap<RouterHash, HashSet<Owner>>,
        pairs: &mut usize,
        subscribed: &mut HashSet<RouterHash>,
        owner: Owner,
        peer: RouterHash,
    ) {
        if subscribed.insert(peer) {
            waiting.entry(peer).or_default().insert(owner);
            *pairs += 1;
        }
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|&(at, _)| at)
    }
    pub fn published(&self) -> bool {
        !self.published.is_empty()
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn clear(&mut self) {
        *self = Self::default();
    }
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.ready.driver.register(cx.waker());
        if self.ready.keys.lock().unwrap().is_empty()
            && self.turn.is_empty()
            && self.changed.is_empty()
        {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
    fn forget(
        waiting: &mut HashMap<RouterHash, HashSet<Owner>>,
        pairs: &mut usize,
        entry: &mut Entry,
        owner: Owner,
    ) {
        for peer in entry.waiting.drain() {
            *pairs -= 1;
            if let Some(group) = waiting.get_mut(&peer) {
                group.remove(&owner);
                group.shrink();
                if group.is_empty() {
                    waiting.remove(&peer);
                }
            }
        }
        entry.waiting.shrink();
        waiting.shrink();
    }
    fn collect(&mut self, now: Instant) {
        self.turn.extend(self.ready.keys.lock().unwrap().drain());
        self.turn.extend(self.changed.iter().copied());
        while let Some(&(at, owner)) = self.deadlines.first() {
            if at > now {
                break;
            }
            self.deadlines.pop_first();
            self.turn.insert(owner);
        }
    }
    pub async fn service(
        &mut self,
        a: &mut Active<'_>,
        links: &mut Links,
        env: &mut impl Env,
        dial: &mut Vec<RouterHash>,
        idle: Option<Duration>,
        budget: &mut Turn,
    ) -> Result<()> {
        let now = env.now();
        self.collect(now);
        if idle >= Some(REDUCE_PATHS) && self.get(&Owner::Router).is_some_and(Paths::can_reduce) {
            self.turn.insert(Owner::Router);
        }
        let exploratory = self.get(&Owner::Router).and_then(Paths::exploratory);
        for owner in self.turn.drain() {
            let Some(entry) = self.entries.get_mut(&owner) else {
                continue;
            };
            budget.spend(env, 4).await;
            let start = dial.len();
            let updated =
                self.changed.remove(&owner) || entry.paths.needs_update(&a.tunnels, now, idle);
            if updated {
                entry.paths.update(a, links, env, dial, idle, exploratory)?;
                Self::forget(&mut self.waiting, &mut self.pairs, entry, owner);
            }
            let paths = &mut entry.paths;
            paths.output(a, links, env, dial);
            // Output can start a dial without a build. Preserve those
            // subscriptions across a maintenance pass while a lane waits.
            for peer in dial[start..].iter().copied().chain(
                paths
                    .waiting()
                    .filter(|peer| updated && !links.ports.contains_key(peer)),
            ) {
                Self::subscribe(
                    &mut self.waiting,
                    &mut self.pairs,
                    &mut entry.waiting,
                    owner,
                    peer,
                );
            }
            let ready = paths.poll(&mut Context::from_waker(&entry.waker));
            if paths.address.as_ref().is_some_and(Address::is_closed) {
                self.deadlines.remove(&(entry.deadline, owner));
                paths.remove(&mut a.tunnels, now);
                Self::forget(&mut self.waiting, &mut self.pairs, entry, owner);
                self.entries.remove(&owner);
                self.published.remove(&owner);
                a.progress.addresses.retired += 1;
                continue;
            }
            if paths.address.as_ref().is_some_and(Address::is_published) {
                if self.published.insert(owner) {
                    a.progress.addresses.published += 1;
                }
            } else {
                self.published.remove(&owner);
            }
            let next = paths.deadline();
            // collect() already removed due entries. A busy address often
            // sends many batches without changing its next maintenance time.
            if entry.deadline <= now || next != entry.deadline {
                if entry.deadline > now {
                    self.deadlines.remove(&(entry.deadline, owner));
                }
                entry.deadline = next;
                self.deadlines.insert((next, owner));
            }
            if ready.is_ready() {
                entry.waker.wake_by_ref();
            }
        }
        self.settle_waiting(&a.owner.budget);
        Ok(())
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
