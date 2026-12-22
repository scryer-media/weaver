// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What becomes of a cross-seed's files, and of the item it was asked for by,
// when the write that stores it is not plainly answered.

use super::*;
use crate::jobs::class::{ClassIntake, CrossSeedCame, CrossSeedMade, CrossSeedWait};
use crate::torrents::snatches::{CrossSeedSnatches, SnatchDecision, SnatchKey, SnatchState};
use weaver_server_torrents::torrents::service::cross_seed::CrossSeedFailure;

fn candidate() -> Vec<u8> {
    let [a, b] = content();
    renamed(&a, &b, false, None)
}

// An item of a feed whose .torrent came.
fn item(db: &Database, guid: u8) -> SnatchKey {
    let key = SnatchKey {
        origin: CrossSeedOrigin::Feed,
        origin_id: 1,
        guid_hash: [guid; 32],
    };
    assert_eq!(db.begin_snatch(key, 5).unwrap(), None);
    db.keep_snatch(key, &candidate(), 5).unwrap();
    key
}

fn decided(db: &Database, key: SnatchKey) -> Option<SnatchDecision> {
    let row = db.snatch(key).unwrap().unwrap();
    assert_eq!(row.state, SnatchState::Fetched);
    row.decision
}

// Stored, though its write was answered with an error: it goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_stored_under_a_lost_answer_is_added() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let seams = &service.inner.holds.seams;
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    let added = service.cross_seed(candidate(), Mode::default());
    let added = added.await.unwrap();
    assert!(!seams.insert_ack_lost.load(Ordering::SeqCst));
    let view = service.torrent(added.job_id).await.unwrap();
    assert_placed(Path::new(&view.storage_dir.unwrap()));
    assert!(held.rig.db.get_torrent(added.job_id).unwrap().is_some());
    service.stop().await;
}

// Not stored, it is undone, and its item is not decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_whose_write_failed_is_undone() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let key = item(&held.rig.db, 1);
    let seams = &service.inner.holds.seams;
    seams.insert_undone.store(true, Ordering::SeqCst);
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    let asker = CrossSeedAsker::feed(1).for_item(key);
    let refused = asked_for(service, candidate(), asker).await.unwrap_err();
    assert!(
        matches!(refused, CrossSeedRefusal::Add(AddError::State(_))),
        "{refused:?}"
    );
    assert_eq!(decided(&held.rig.db, key), None);
    held.assert_nothing_added().await;
    service.stop().await;
}

// Not known to be stored or not, nothing of it is taken away: it may be
// there, and is after the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_that_may_be_stored_keeps_its_files() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let seams = &service.inner.holds.seams;
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    seams.insert_unread.store(true, Ordering::SeqCst);
    let refused = service.cross_seed(candidate(), Mode::default()).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused, CrossSeedRefusal::Failed(CrossSeedFailure::Unsure));
    assert_eq!(refused.wait(), Some(CrossSeedWait::Store));
    assert_placed(&held.place().join("no-tracker").join("Other"));
    service.stop().await;

    let rig = &held.rig;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    let stored = rig.db.list_torrents().unwrap();
    let added = stored.iter().find(|one| one.job_id != held.source).unwrap();
    assert!(again.torrent(added.job_id).await.is_some());
    again.stop().await;
}

// The torrent and what it decides of its item are one write. Asked for by it
// again, it is the one that was made; by another item, it is here already.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_decides_its_item_as_it_is_stored() {
    let held = Held::new().await;
    let (service, db) = (&held.rig.service, &held.rig.db);
    let [key, other] = [item(db, 1), item(db, 2)];
    let asker = CrossSeedAsker::feed(1);
    let came = asked_for(service, candidate(), asker.for_item(key)).await;
    let Ok(CrossSeedOutcome::Added(added)) = came else {
        panic!("{came:?}");
    };
    assert_eq!(decided(db, key), Some(SnatchDecision::Added));
    let made = Some((added.job_id, SnatchDecision::Added));
    assert_eq!(db.snatch_made(key).unwrap(), made);
    assert_eq!(db.snatch_metainfo(key).unwrap(), None);

    let class = service.class();
    let intake: &dyn ClassIntake = class.intake().unwrap();
    for (key, expected) in [
        (
            key,
            CrossSeedCame::Made(CrossSeedMade {
                job_id: added.job_id,
                decision: SnatchDecision::Added,
            }),
        ),
        (other, CrossSeedCame::Refused(SnatchDecision::AlreadyHeld)),
    ] {
        let asked = intake.cross_seed(candidate(), asker.for_item(key), Reached::default());
        assert_eq!(asked.await.unwrap().came, expected);
    }
    service.stop().await;
}
