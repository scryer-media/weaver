// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Unbounded},
    sync::Mutex as Lock,
    task::{Context, Waker},
};

use super::*;
use crate::{
    AddressSource, BoxFuture, Delta, FamilyCaps, HistoryBytes, RouteKey, RouterInfoBytes,
    RouterNet, StoredHistory, StoredRouter,
    sim::{SimEnv, SimNet, Simulation},
};
use tokio::sync::oneshot;

const NOW: u64 = 1_700_000_000;

#[derive(Default)]
struct Rows {
    id: Option<Identity>,
    unreadable: bool,
    fail_commit: bool,
    pause_commit: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    fail_save: bool,
    lose_save_reply: bool,
    commits: usize,
    saves: usize,
    router_pages: usize,
    router_reads: usize,
    history_pages: usize,
    routers: BTreeMap<RouterHash, StoredRouter>,
    history: BTreeMap<RouterHash, StoredHistory>,
}

#[derive(Default)]
pub(crate) struct Fake(Lock<Rows>);

impl Fake {
    pub(crate) fn pause_next_commit(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, started) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let mut rows = self.0.lock().unwrap();
        assert!(rows.pause_commit.replace((entered, wait)).is_none());
        (started, release)
    }
}

fn page<T: Clone>(
    rows: &BTreeMap<RouterHash, T>,
    after: Option<RouterHash>,
    limit: usize,
) -> Page<T> {
    let mut iter = rows.range((after.map_or(Unbounded, Excluded), Unbounded));
    let rows = iter
        .by_ref()
        .take(limit)
        .map(|(_, row)| row.clone())
        .collect();
    Page {
        rows,
        more: iter.next().is_some(),
    }
}

impl RouterStore for Fake {
    fn load_identity(&self) -> BoxFuture<'_, std::result::Result<Option<Identity>, IdentityError>> {
        Box::pin(async {
            let db = self.0.lock().unwrap();
            if db.unreadable {
                return Err(IdentityError::Unreadable);
            }
            Ok(db.id.clone())
        })
    }

    fn commit_identity<'a>(
        &'a self,
        id: &'a Identity,
    ) -> BoxFuture<'a, std::result::Result<(), StoreFault>> {
        Box::pin(async {
            let pause = self.0.lock().unwrap().pause_commit.take();
            if let Some((entered, wait)) = pause {
                entered.send(()).unwrap();
                wait.await.unwrap();
            }
            let mut db = self.0.lock().unwrap();
            if db.fail_commit {
                return Err(StoreFault::Unavailable);
            }
            db.id = Some(id.clone());
            db.commits += 1;
            db.unreadable = false;
            Ok(())
        })
    }

    fn load_routers(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, std::result::Result<Page<StoredRouter>, StoreFault>> {
        Box::pin(async move {
            let mut db = self.0.lock().unwrap();
            assert_eq!(limit, PAGE);
            db.router_pages += 1;
            Ok(page(&db.routers, after, limit))
        })
    }

    fn load_router(
        &self,
        hash: RouterHash,
    ) -> BoxFuture<'_, std::result::Result<Option<StoredRouter>, StoreFault>> {
        Box::pin(async move {
            let mut db = self.0.lock().unwrap();
            db.router_reads += 1;
            Ok(db.routers.get(&hash).cloned())
        })
    }

    fn load_history(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, std::result::Result<Page<StoredHistory>, StoreFault>> {
        Box::pin(async move {
            let mut db = self.0.lock().unwrap();
            assert_eq!(limit, HISTORY_PAGE);
            db.history_pages += 1;
            Ok(page(&db.history, after, limit))
        })
    }

    fn save(&self, delta: Delta) -> BoxFuture<'_, std::result::Result<(), StoreFault>> {
        Box::pin(async move {
            assert!(!delta.is_empty());
            let mut db = self.0.lock().unwrap();
            if db.fail_save {
                return Err(StoreFault::Unavailable);
            }
            db.saves += 1;
            for hash in delta.routers_removed {
                db.routers.remove(&hash);
            }
            for row in delta.routers {
                db.routers.insert(row.hash, row);
            }
            for hash in delta.history_removed {
                db.history.remove(&hash);
            }
            for row in delta.history {
                db.history.insert(row.hash, row);
            }
            if std::mem::take(&mut db.lose_save_reply) {
                return Err(StoreFault::Unavailable);
            }
            Ok(())
        })
    }

    fn prune(&self, prune: Prune) -> BoxFuture<'_, std::result::Result<bool, StoreFault>> {
        Box::pin(async move {
            let mut db = self.0.lock().unwrap();
            // A small batch makes a clear span several transactions.
            let mut left = 16;
            let mut batch = || {
                if left == 0 {
                    return true;
                }
                left -= 1;
                false
            };
            let mut more = false;
            db.routers.retain(|_, row| {
                if prune.routers_kept == 0 || row.published_at < prune.routers_before {
                    let keep = batch();
                    more |= keep;
                    keep
                } else {
                    true
                }
            });
            db.history.retain(|_, row| {
                if prune.history_kept == 0 || row.last_used_at < prune.history_before {
                    let keep = batch();
                    more |= keep;
                    keep
                } else {
                    true
                }
            });
            Ok(more)
        })
    }
}

struct Lab {
    sim: Simulation,
    env: SimEnv,
    net: SimNet,
    db: Arc<Fake>,
    recovery: Recovery,
    dir: Directory,
}

fn caps(addr: SocketAddr) -> FamilyCaps {
    FamilyCaps {
        udp_payload_max: None,
        inbound: Some((addr, AddressSource::Configured)),
        ..Default::default()
    }
}

impl Lab {
    fn new() -> Self {
        Self::with_budget(Budget::new(64).unwrap())
    }

    fn with_budget(budget: Budget) -> Self {
        let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(NOW));
        let addr = SocketAddr::from(([192, 0, 2, 1], 17777));
        let net = sim.router(addr, RouteKey([1; 32]), caps(addr));
        let env = sim.env(91);
        let dir = if budget.has_reseed_reserve() {
            Directory::routed(budget.clone(), net.capabilities().borrow().clone()).unwrap()
        } else {
            Directory::new(budget.clone()).unwrap()
        };
        let db = Arc::new(Fake::default());
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        let recovery = Recovery::new(
            db.clone(),
            budget,
            workers,
            crate::directory::DEFAULT_ROUTERS as usize,
        );
        Self {
            sim,
            env,
            net,
            db,
            recovery,
            dir,
        }
    }

    async fn start(&mut self, reset: bool) -> Result<Running> {
        self.recovery
            .start(&mut self.env, self.net.capabilities(), None, reset)
            .await
    }

    fn peer(&mut self) -> Verified {
        let id = identity::prepare(
            None,
            &mut self.env,
            RouteKey([2; 32]),
            None,
            UnixSeconds(NOW),
        )
        .unwrap();
        let wire = identity::sign(&id, NOW * 1000, b"4", None).unwrap();
        Verified::parse(wire, NOW * 1000).unwrap()
    }
}

#[tokio::test]
async fn udp_identity_tracks_the_encrypted_identity_and_never_advertises_a_hidden_ip() {
    let mut lab = Lab::new();
    let mut previous = None;
    for (route, max, rotates) in [(1, 1280, true), (1, 1400, false), (2, 1400, true)] {
        let addr = SocketAddr::from(([192, 0, 2, route], 12000 + max));
        let net = lab.sim.router(
            addr,
            RouteKey([route; 32]),
            FamilyCaps {
                udp_payload_max: Some(max),
                ..caps(addr)
            },
        );
        let run = lab
            .recovery
            .start(&mut lab.env, net.capabilities(), None, false)
            .await
            .unwrap();
        let (udp, intro) = run.udp_keys().unwrap();
        let key = udp.public_key().unwrap();
        assert_ne!(key, run.static_key().unwrap().public_key().unwrap());
        let ri = Verified::parse(run.local(), NOW * 1000).unwrap();
        let advertised = ri
            .view()
            .addresses()
            .find(|v| v.transport == b"SSU2")
            .unwrap()
            .options;
        assert!(advertised.get(b"host").is_none() && advertised.get(b"port").is_none());
        assert_eq!(
            advertised.get(b"pq").unwrap(),
            if max == 1280 { b"3" } else { b"4" }
        );
        assert_eq!(
            crate::tcp::record::key(advertised.get(b"i")).unwrap(),
            intro
        );
        assert_eq!(crate::tcp::record::key(advertised.get(b"s")).unwrap(), key);
        assert_eq!(previous != Some((key, intro)), rotates);
        previous = Some((key, intro));
    }
}

#[tokio::test]
async fn crash_and_clean_restart_keep_the_identity_and_link_key() {
    let mut lab = Lab::new();
    let run = lab.start(false).await.unwrap();
    let local = Verified::parse(run.local(), NOW * 1000).unwrap();
    let key = run.static_key().unwrap().public_key().unwrap();
    let port = run.listen_port();
    assert!(lab.db.0.lock().unwrap().id.is_some());
    drop(run);
    lab.sim.advance(Duration::from_secs(7));
    let mut run = lab.start(false).await.unwrap();
    assert_eq!(run.listen_port(), port);
    assert_eq!(run.static_key().unwrap().public_key().unwrap(), key);
    assert_eq!(run.last_stopped_at(), UnixSeconds(NOW + 7));
    assert_eq!(
        Verified::parse(run.local(), wall(&lab.env).unwrap())
            .unwrap()
            .hash(),
        local.hash()
    );
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    assert!(matches!(run.static_key(), Err(Error::Stale)));
    lab.sim.advance(Duration::from_secs(5));
    let resumed = lab.start(false).await.unwrap();
    assert_eq!(resumed.last_stopped_at(), UnixSeconds(NOW + 7));
    let rows = lab.db.0.lock().unwrap();
    assert_eq!(rows.commits, 3);
    assert_eq!(rows.id.as_ref().unwrap().last_shutdown_at, None);
}

#[tokio::test]
async fn route_or_ip_change_rotates_but_a_port_change_does_not() {
    let mut lab = Lab::new();
    let key = RouteKey([7; 32]);
    let mut previous = None;
    let mut retained = None;
    for (host, port, route, rotates) in [
        (1, 12000, key, true),
        (1, 12001, key, false),
        (2, 12001, key, true),
        (2, 12002, RouteKey([9; 32]), true),
    ] {
        let addr = SocketAddr::from(([192, 0, 2, host], port));
        let net = lab.sim.router(addr, route, caps(addr));
        let run = lab
            .recovery
            .start(&mut lab.env, net.capabilities(), Some(addr), false)
            .await
            .unwrap();
        let signed = weaver_i2p_proto::record::RouterInfo::parse(&run.local, ROUTER_INFO_MAX)
            .unwrap()
            .verify()
            .unwrap();
        assert!(
            signed
                .addresses()
                .all(|addr| addr.options.get(b"host").is_none())
        );
        assert_eq!(previous != Some(signed.hash()), rotates);
        if route == key {
            assert_eq!(
                *retained.get_or_insert(run.listen_port()),
                run.listen_port()
            );
        }
        previous = Some(signed.hash());
        net.change(None);
        assert!(matches!(run.static_key(), Err(Error::Stale)));
    }
}

#[tokio::test]
async fn unreadable_identity_and_failed_commit_never_replace_keys() {
    let mut lab = Lab::new();
    drop(lab.start(false).await.unwrap());
    let initial = lab.db.0.lock().unwrap().id.clone();
    lab.db.0.lock().unwrap().unreadable = true;
    assert!(matches!(lab.start(false).await, Err(Error::Unreadable)));
    lab.db.0.lock().unwrap().fail_commit = true;
    assert!(matches!(lab.start(true).await, Err(Error::Store(_))));
    assert_eq!(lab.db.0.lock().unwrap().id, initial);
    {
        let mut db = lab.db.0.lock().unwrap();
        db.unreadable = false;
        db.fail_commit = false;
        db.id.as_mut().unwrap().keys.truncate(1);
    }
    assert!(matches!(lab.start(false).await, Err(Error::Unreadable)));
    drop(lab.start(true).await.unwrap());
    assert_ne!(lab.db.0.lock().unwrap().id, initial);
}

#[tokio::test]
async fn a_record_that_cannot_be_built_keeps_the_saved_identity() {
    let mut lab = Lab::new();
    let run = lab.start(false).await.unwrap();
    let saved = lab.db.0.lock().unwrap().id.clone().unwrap();
    // A caps value past one length byte cannot be encoded.
    let failed = identity::sign(&saved, NOW * 1000, &[b'4'; 256], None);
    assert!(matches!(
        failed,
        Err(Error::Record(weaver_i2p_proto::record::Error::TooLong))
    ));
    let failure = crate::driver::Error::Storage(failed.unwrap_err());
    assert_eq!(
        crate::driver::State::failure(&failure),
        crate::driver::State::Blocked(crate::driver::Reason::LocalRecord)
    );
    // No published address: the route cause reaches the caller unchanged.
    let publication = run.publication(&lab.env, b'L').unwrap().await;
    assert!(matches!(publication, Err(Error::Route)));
    drop(run);
    assert_eq!(lab.db.0.lock().unwrap().id.as_ref(), Some(&saved));
    drop(lab.start(false).await.unwrap());
}

#[tokio::test]
async fn reset_fences_the_periodic_save_queued_behind_it() {
    let mut lab = Lab::new();
    let mut old = lab.start(false).await.unwrap();
    let peer = lab.peer();
    lab.dir.direct(peer).unwrap();
    lab.sim.advance(SAVE_INTERVAL);
    let gate = lab.recovery.0.writer.lock().await;
    let mut reset_env = lab.sim.env(202);
    let mut reset =
        Box::pin(
            lab.recovery
                .start(&mut reset_env, lab.net.capabilities(), None, true),
        );
    let mut save = Box::pin(old.save_due(&mut lab.dir, &lab.env));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(reset.as_mut().poll(&mut cx).is_pending());
    assert!(save.as_mut().poll(&mut cx).is_pending());
    drop(gate);
    let _new = reset.await.unwrap();
    assert!(matches!(save.await, Err(Error::Stale)));
    assert_eq!(lab.db.0.lock().unwrap().saves, 0);
}

fn key(id: usize) -> RouterHash {
    let mut hash = [0; 32];
    hash[..8].copy_from_slice(&(id as u64).to_be_bytes());
    RouterHash::new(hash)
}

// Rows the restore rejects are charged to Control until the checkpoint
// that deletes them, then given back.
#[tokio::test]
async fn rejected_restore_rows_are_charged_until_their_delete_is_saved() {
    let mut lab = Lab::new();
    {
        let mut db = lab.db.0.lock().unwrap();
        for id in 0..300 {
            let hash = key(id);
            db.routers.insert(
                hash,
                StoredRouter {
                    hash,
                    info: RouterInfoBytes::new(Bytes::from_static(b"bad")).unwrap(),
                    format_version: 1,
                    published_at: UnixSeconds(NOW),
                },
            );
        }
    }
    let mut run = lab.start(false).await.unwrap();
    run.restore(&mut lab.dir, &lab.env).await.unwrap();
    assert_eq!(run.invalid.len(), 300);
    assert_eq!(run.invalid_bytes.bytes(), ordered_bytes::<RouterHash>(300));
    lab.sim.advance(SAVE_INTERVAL);
    run.save_due(&mut lab.dir, &lab.env).await.unwrap();
    assert!(run.invalid.is_empty());
    assert_eq!(run.invalid_bytes.bytes(), 0);
    assert!(lab.db.0.lock().unwrap().routers.is_empty());
}

#[tokio::test]
async fn lost_save_reply_preserves_evictions_and_working_slots_under_pressure() {
    let budget = Budget::configured(64).unwrap();
    let mut lab = Lab::with_budget(budget.clone());
    let mut run = lab.start(false).await.unwrap();
    let slots = crate::driver::MIN_KNOWN;
    let baseline = budget.used(Class::Directory);
    let mut first = Vec::new();
    for _ in 0..=slots {
        let peer = lab.peer();
        first.push(peer.hash());
        lab.dir.direct(peer).unwrap();
    }
    run.invalid
        .extend((0..crate::directory::CHECKPOINT_ROUTERS).map(key));
    for hash in &first {
        run.observe(&mut lab.dir, *hash, UnixSeconds(NOW), Outcome::Refused)
            .unwrap();
    }
    // The save charges its checkpoint from the general Control bytes
    // before the pressure takes the rest.
    let shared = run.shared.clone();
    let gate = shared.writer.lock().await;
    lab.db.0.lock().unwrap().lose_save_reply = true;
    let ticket = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    let free = |class| budget.general_limit(class) - budget.used(class);
    let _control = budget.charge(Class::Control, free(Class::Control)).unwrap();
    let held = budget
        .charge(Class::Directory, free(Class::Directory))
        .unwrap();
    let mut waiting = Box::pin(budget.wait(Class::Control, 1));
    assert!(futures::poll!(&mut waiting).is_pending());
    let rows = lab.dir.row_bytes();
    // The expired routers take their profiles with them, and the rows
    // past the reseed's go back.
    lab.dir.expire((NOW + MAX_AGE_SECS + 1) * 1000);
    assert_eq!(lab.dir.row_bytes(), 0);
    // Recovery's share of those rows goes to the waiting charge; nothing
    // after it gives control bytes back.
    assert!(futures::poll!(&mut waiting).is_ready());
    let _rest = budget
        .charge(Class::Control, budget.free(Class::Control))
        .unwrap();
    let mut waiting = Box::pin(budget.wait(Class::Control, 1));
    assert!(futures::poll!(&mut waiting).is_pending());
    // Variable wire bytes are still owned by the writer. Replacements
    // may use every reserved working slot without touching its charge.
    assert_eq!(free(Class::Directory), rows);
    let mut second = Vec::new();
    for _ in 0..slots {
        let peer = lab.peer();
        second.push(peer.hash());
        assert!(lab.dir.direct(peer).unwrap());
    }
    for hash in &second {
        run.observe(
            &mut lab.dir,
            *hash,
            UnixSeconds(NOW),
            Outcome::Built { ms: 10 },
        )
        .unwrap();
    }
    drop(gate);
    ticket.drain(&mut run, &mut lab.dir).await;
    assert_eq!(lab.db.0.lock().unwrap().routers.len(), slots + 1);
    assert_eq!(lab.dir.change_counts(), (slots, slots + 1));
    // A new profile is charged as it is made, so none was under the
    // pressure; the evicted profiles' tombstones are kept.
    assert_eq!(lab.dir.profile_counts(), (0, slots + 1));
    drop(held);
    assert_eq!(budget.used(Class::Directory), baseline);
    // The shutdown save charges its checkpoint from the general Control
    // bytes too, so the pressure ends first.
    drop((waiting, _rest, _control));
    for hash in &second {
        run.observe(
            &mut lab.dir,
            *hash,
            UnixSeconds(NOW),
            Outcome::Built { ms: 10 },
        )
        .unwrap();
    }
    assert_eq!(lab.dir.profile_counts(), (slots, slots + 1));
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    // Only the profiles were refused.
    assert_eq!(budget.snapshot().get(Class::Control).refusals, slots as u64);
    let db = lab.db.0.lock().unwrap();
    assert_eq!(db.saves, 2);
    assert_eq!(db.routers.len(), slots);
    assert_eq!(db.history.len(), slots);
    assert!(!db.history.contains_key(&first[0]));
    assert!(second.iter().all(|h| db.history.contains_key(h)));
}

#[tokio::test]
async fn checkpoints_reserve_only_dirty_rows_and_skip_idle_writes_under_pressure() {
    let mut lab = Lab::new();
    let mut run = lab.start(false).await.unwrap();
    let budget = run.shared.budget.clone();
    let class = Class::Control;
    let available = budget.limit(class) - budget.used(class);
    let all = budget.charge(class, available).unwrap();
    assert!(run.start_save(&mut lab.dir, &lab.env).unwrap().is_none());
    drop(all);
    // The row and its profile are charged as they are made.
    let peer = lab.peer();
    let hash = peer.hash();
    lab.dir.direct(peer).unwrap();
    run.observe(
        &mut lab.dir,
        hash,
        UnixSeconds(NOW),
        Outcome::Built { ms: 10 },
    )
    .unwrap();
    let available = budget.limit(class) - budget.used(class);
    let all = budget.charge(class, available).unwrap();
    assert!(matches!(
        run.start_save(&mut lab.dir, &lab.env),
        Err(Error::Budget(_))
    ));
    assert_eq!(lab.dir.change_counts(), (1, 0));
    assert_eq!(lab.dir.profile_counts(), (1, 0));
    drop(all);
    let _held = budget.charge(class, available - 2048).unwrap();
    let mut ticket = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    ticket.finish(&mut run, &mut lab.dir).await;
    assert!(run.start_save(&mut lab.dir, &lab.env).unwrap().is_none());
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    let db = lab.db.0.lock().unwrap();
    assert_eq!(db.saves, 1);
    assert!(db.routers.contains_key(&hash) && db.history.contains_key(&hash));
}

#[tokio::test]
async fn checkpoint_waiter_cancellation_keeps_order_and_the_latest_observation() {
    let mut lab = Lab::new();
    let mut run = lab.start(false).await.unwrap();
    let peer = lab.peer();
    let hash = peer.hash();
    lab.dir.direct(peer).unwrap();
    run.observe(
        &mut lab.dir,
        hash,
        UnixSeconds(NOW),
        Outcome::Built { ms: 10 },
    )
    .unwrap();
    let shared = run.shared.clone();
    let held = shared.writer.lock().await;
    let mut old = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    assert!(futures::poll!(std::pin::pin!(old.finish(&mut run, &mut lab.dir))).is_pending());
    drop(old);
    run.observe(
        &mut lab.dir,
        hash,
        UnixSeconds(NOW - 1),
        Outcome::Built { ms: 12 },
    )
    .unwrap();
    drop(held);
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    assert_eq!(lab.db.0.lock().unwrap().saves, 2);
    lab.dir.clear();
    let mut next = lab.start(false).await.unwrap();
    next.restore(&mut lab.dir, &lab.env).await.unwrap();
    let profile = lab.dir.profile(&hash, UnixSeconds(NOW)).unwrap();
    assert_eq!(profile.successes, 2 * UNIT);
    assert_eq!(profile.last_response_ms, Some(12));
    assert_eq!(
        lab.db.0.lock().unwrap().history[&hash].last_used_at,
        UnixSeconds(NOW)
    );
}

#[tokio::test]
async fn clear_fences_the_old_ticket_and_preserves_the_other_dirty_class() {
    for scope in [Clear::Routers, Clear::History] {
        let mut lab = Lab::new();
        let mut run = lab.start(false).await.unwrap();
        let peer = lab.peer();
        let hash = peer.hash();
        lab.dir.direct(peer).unwrap();
        run.observe(
            &mut lab.dir,
            hash,
            UnixSeconds(NOW),
            Outcome::Built { ms: 10 },
        )
        .unwrap();
        let shared = run.shared.clone();
        let held = shared.writer.lock().await;
        let mut stale = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
        run.observe(
            &mut lab.dir,
            hash,
            UnixSeconds(NOW),
            Outcome::Built { ms: 20 },
        )
        .unwrap();
        let mut clear = Box::pin(run.clear(&mut lab.dir, scope));
        assert!(
            clear
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(held);
        clear.await.unwrap();
        let fresh = lab.peer();
        let kept = fresh.hash();
        lab.dir.direct(fresh).unwrap();
        let mut current = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
        stale.finish(&mut run, &mut lab.dir).await;
        assert!(run.pending.is_some());
        current.finish(&mut run, &mut lab.dir).await;
        run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
        let db = lab.db.0.lock().unwrap();
        assert!(db.routers.contains_key(&kept));
        assert_eq!(
            db.routers.contains_key(&hash),
            matches!(scope, Clear::History)
        );
        // A router's profile is cleared with it.
        assert!(!db.history.contains_key(&hash));
    }
}

#[tokio::test]
async fn wind_down_checkpoints_late_edits_once_and_disarms_the_timer() {
    let mut lab = Lab::new();
    let mut run = lab.start(false).await.unwrap();
    assert_eq!(run.idle_save_deadline(&lab.dir).unwrap(), None);
    let first = lab.peer();
    let hash = first.hash();
    lab.dir.direct(first).unwrap();
    lab.sim.advance(SAVE_INTERVAL);
    let mut first = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    run.observe(
        &mut lab.dir,
        hash,
        UnixSeconds(NOW),
        Outcome::Built { ms: 42 },
    )
    .unwrap();
    assert_eq!(run.idle_save_deadline(&lab.dir).unwrap(), None);
    first.finish(&mut run, &mut lab.dir).await;
    assert_eq!(
        run.idle_save_deadline(&lab.dir).unwrap(),
        Some(lab.env.now() + SAVE_INTERVAL)
    );
    lab.sim.advance(SAVE_INTERVAL);
    let mut last = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    last.finish(&mut run, &mut lab.dir).await;
    lab.sim.advance(SAVE_INTERVAL);
    assert_eq!(run.idle_save_deadline(&lab.dir).unwrap(), None);
    let db = lab.db.0.lock().unwrap();
    assert_eq!(db.saves, 2);
    assert!(db.history.contains_key(&hash));
}

#[tokio::test]
async fn background_save_preserves_new_edits_and_retries_at_shutdown() {
    let mut lab = Lab::new();
    let mut run = lab.start(false).await.unwrap();
    let first = lab.peer();
    let last = lab.peer();
    let hashes = [first.hash(), last.hash()];
    lab.dir.direct(first).unwrap();
    let gate = run.shared.clone();
    let held = gate.writer.lock().await;
    let mut batch = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    lab.dir.direct(last).unwrap();
    assert_eq!(lab.dir.changes().routers[0].hash, hashes[1]);
    drop(held);
    batch.finish(&mut run, &mut lab.dir).await;
    assert_eq!(lab.dir.changes().routers[0].hash, hashes[1]);
    lab.db.0.lock().unwrap().fail_save = true;
    let batch = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    batch.drain(&mut run, &mut lab.dir).await;
    lab.db.0.lock().unwrap().fail_save = false;
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    let db = lab.db.0.lock().unwrap();
    assert_eq!(db.saves, 2);
    for h in hashes {
        assert!(db.routers.contains_key(&h));
    }
}

#[tokio::test]
async fn changed_rows_are_retried_and_history_expires_after_inactivity() {
    let mut lab = Lab::new();
    let mut run = lab.start(false).await.unwrap();
    let peer = lab.peer();
    let hash = peer.hash();
    run.observe(&mut lab.dir, hash, UnixSeconds(NOW), Outcome::Refused)
        .unwrap();
    assert_eq!(lab.dir.profile(&hash, UnixSeconds(NOW)), None);
    lab.dir.direct(peer).unwrap();
    run.observe(
        &mut lab.dir,
        hash,
        UnixSeconds(NOW),
        Outcome::Built { ms: 42 },
    )
    .unwrap();
    run.observe(&mut lab.dir, hash, UnixSeconds(NOW), Outcome::Refused)
        .unwrap();
    run.save_due(&mut lab.dir, &lab.env).await.unwrap();
    assert_eq!(lab.db.0.lock().unwrap().saves, 0);
    lab.sim.advance(SAVE_INTERVAL);
    lab.db.0.lock().unwrap().fail_save = true;
    assert!(run.save_due(&mut lab.dir, &lab.env).await.is_err());
    lab.db.0.lock().unwrap().fail_save = false;
    lab.sim.advance(SAVE_INTERVAL);
    run.save_due(&mut lab.dir, &lab.env).await.unwrap();
    lab.sim.advance(SAVE_INTERVAL);
    run.save_due(&mut lab.dir, &lab.env).await.unwrap();
    assert_eq!(lab.db.0.lock().unwrap().saves, 1);
    drop(run);
    lab.dir.clear();
    let mut run = lab.start(false).await.unwrap();
    run.restore(&mut lab.dir, &lab.env).await.unwrap();
    assert_eq!(
        lab.dir.profile(&hash, UnixSeconds(NOW)),
        Some(Profile {
            successes: UNIT,
            failures: UNIT,
            last_response_ms: Some(42),
        })
    );
    lab.sim.advance(Duration::from_secs(history::AGE));
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    let rows = lab.db.0.lock().unwrap();
    assert!(rows.history.is_empty());
    assert!(rows.routers.contains_key(&hash));
}

#[test]
fn restore_rejects_oversized_pages_before_advancing_the_cursor() {
    for (cap, size) in [
        (crate::directory::DEFAULT_ROUTERS as usize, PAGE),
        (history::LIMIT, HISTORY_PAGE),
    ] {
        let mut cursor = Cursor::new(cap, size);
        let mut page = Page {
            rows: (0..=size).map(key).collect(),
            more: false,
        };
        assert!(matches!(cursor.advance(&page, |r| *r), Err(Error::Page)));
        page.rows.pop();
        cursor.advance(&page, |r| *r).unwrap();
        assert_eq!(cursor.remaining, cap - size);
    }
}

#[tokio::test]
async fn restore_pages_validate_metadata_and_clears_never_recreate_old_rows() {
    let mut lab = Lab::new();
    let mut run = lab.start(false).await.unwrap();
    for _ in 0..=HISTORY_PAGE {
        let peer = lab.peer();
        let hash = peer.hash();
        lab.dir.direct(peer).unwrap();
        run.observe(
            &mut lab.dir,
            hash,
            UnixSeconds(NOW),
            Outcome::Built { ms: 1 },
        )
        .unwrap();
    }
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    drop(run);
    lab.dir.clear();
    {
        let mut db = lab.db.0.lock().unwrap();
        let mut peers = db.routers.values_mut();
        peers.next().unwrap().published_at.0 -= 1;
        peers.next().unwrap().info = RouterInfoBytes::new(Bytes::from_static(b"bad")).unwrap();
        peers.next().unwrap().published_at.0 -= MAX_AGE_SECS + 1;
        db.history.values_mut().next().unwrap().history = HistoryBytes::new(Bytes::new()).unwrap();
    }
    // Keep both lists over a page after pruning one stale row.
    let extra = lab.peer();
    let hash = extra.hash();
    lab.db.0.lock().unwrap().routers.insert(
        hash,
        StoredRouter {
            hash,
            info: RouterInfoBytes::new(extra.wire().clone()).unwrap(),
            format_version: 1,
            published_at: UnixSeconds(NOW),
        },
    );
    let mut run = lab.start(false).await.unwrap();
    run.restore(&mut lab.dir, &lab.env).await.unwrap();
    assert_eq!(lab.dir.len(), HISTORY_PAGE - 1);
    lab.sim.advance(SAVE_INTERVAL);
    run.save_due(&mut lab.dir, &lab.env).await.unwrap();
    {
        let db = lab.db.0.lock().unwrap();
        assert_eq!((db.router_pages, db.history_pages), (5, 2));
        assert_eq!(db.routers.len(), HISTORY_PAGE - 1);
        // The profiles of the three routers left out go with them; the
        // unreadable profile is one of theirs.
        assert_eq!(db.history.len(), HISTORY_PAGE - 2);
    }
    run.observe(
        &mut lab.dir,
        hash,
        UnixSeconds(NOW),
        Outcome::Built { ms: 2 },
    )
    .unwrap();
    run.clear(&mut lab.dir, Clear::Routers).await.unwrap();
    assert!(lab.dir.is_empty());
    assert!(lab.dir.profile(&hash, UnixSeconds(NOW)).is_none());
    let peer = lab.peer();
    let kept = peer.hash();
    lab.dir.direct(peer).unwrap();
    run.clear(&mut lab.dir, Clear::History).await.unwrap();
    run.shutdown(&mut lab.dir, &lab.env).await.unwrap();
    let db = lab.db.0.lock().unwrap();
    assert!(db.history.is_empty());
    assert_eq!(db.routers.len(), 1);
    assert!(db.routers.contains_key(&kept));
}

#[test]
fn history_is_capped_even_under_churn_between_saves() {
    let mut history = history::History::default();
    let hashes: Vec<_> = (0..history::LIMIT * 2).map(key).collect();
    for slot in 0..hashes.len() as u32 {
        history.observe(slot, UnixSeconds(NOW), Outcome::Built { ms: 10 });
        history.expire(&hashes, UnixSeconds(NOW));
    }
    let mut delta = Delta::default();
    history.changes(&hashes, &mut delta);
    assert_eq!(delta.history.len(), history::LIMIT);
    assert!(delta.history_removed.is_empty());
    assert_eq!(history.get(0, UnixSeconds(NOW)), None);
}

mod driver;

#[tokio::test]
async fn an_evicted_record_is_read_back_by_key_and_verified() {
    let mut lab = Lab::new();
    let mut run = lab.start(false).await.unwrap();
    let hashes: Vec<_> = (0..3)
        .map(|_| {
            let peer = lab.peer();
            let hash = peer.hash();
            lab.dir.direct(peer).unwrap();
            hash
        })
        .collect();
    let ticket = run.start_save(&mut lab.dir, &lab.env).unwrap().unwrap();
    ticket.drain(&mut run, &mut lab.dir).await;
    assert_eq!(lab.db.0.lock().unwrap().routers.len(), 3);
    lab.dir.set_cache_limit(1);
    let missing: Vec<_> = hashes
        .iter()
        .filter(|h| lab.dir.get(h).is_none())
        .copied()
        .collect();
    assert_eq!(missing.len(), 2);
    let wanted = lab.dir.take_wanted(16);
    assert_eq!(wanted.len(), 2);
    for (slot, hash) in wanted {
        let (back, record) = run.load_router(slot, hash, NOW * 1000).await.unwrap();
        assert_eq!(record.hash(), hash);
        lab.dir.loaded(back, record);
    }
    assert_eq!(lab.db.0.lock().unwrap().router_reads, 2);
    assert!(lab.dir.get(&missing[1]).is_some());
    // A router the store does not hold comes back as nothing.
    let stranger = lab.peer();
    let hash = stranger.hash();
    lab.dir.direct(stranger).unwrap();
    let slot = lab.dir.take_wanted(16).first().map(|w| w.0);
    assert!(slot.is_none());
    lab.db.0.lock().unwrap().routers.remove(&missing[1]);
    lab.dir.set_cache_limit(0);
    assert!(lab.dir.get(&missing[1]).is_none());
    let (slot, _) = lab.dir.take_wanted(16)[0];
    assert!(
        run.load_router(slot, missing[1], NOW * 1000)
            .await
            .is_none()
    );
    assert!(lab.dir.contains(&hash));
}
