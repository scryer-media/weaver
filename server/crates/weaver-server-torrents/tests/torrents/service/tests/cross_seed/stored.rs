// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What becomes of a cross-seed's files, and of the item it was asked for by,
// when the write that stores it is not plainly answered.

use super::*;
use crate::jobs::class::{ClassIntake, CrossSeedCame, CrossSeedMade};
use crate::jobs::working_dir::{UNFINISHED_DIR_MARK, is_unfinished_output_dir};
use crate::torrents::snatches::{
    CrossSeedSnatches, KeptMetainfo, SnatchDecision, SnatchKey, SnatchState,
};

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

// Its write refused, or its commit not answered and its row not there or not
// to be read: it is undone, and its item is not decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_whose_write_failed_is_undone() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let key = item(&held.rig.db, 1);
    let seams = &service.inner.holds.seams;
    for failing in [
        &[&seams.insert_refused][..],
        &[&seams.insert_ack_lost, &seams.insert_undone],
        &[
            &seams.insert_ack_lost,
            &seams.insert_undone,
            &seams.insert_unread,
        ],
    ] {
        for seam in failing {
            seam.store(true, Ordering::SeqCst);
        }
        let asker = CrossSeedAsker::feed(1).for_item(key);
        let refused = asked_for(service, candidate(), asker).await.unwrap_err();
        assert!(
            matches!(refused, CrossSeedRefusal::Add(AddError::State(_))),
            "{refused:?}"
        );
        for seam in failing {
            assert!(!seam.load(Ordering::SeqCst));
        }
        assert_eq!(decided(&held.rig.db, key), None);
        held.assert_nothing_added().await;
    }
    service.stop().await;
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
    assert_eq!(db.snatch_metainfo(key).unwrap(), KeptMetainfo::Gone);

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

// Makes hard links, once it is let.
struct Gate {
    began: tokio::sync::mpsc::UnboundedSender<()>,
    go: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Links for Gate {
    fn clone_file(&self, source: &DiskFile, to: &Location) -> io::Result<Linked> {
        HARD_LINKS.clone_file(source, to)
    }

    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
        let _ = self.began.send(());
        // Closed once it is let.
        let _ = self.go.lock().unwrap().recv();
        HARD_LINKS.hard_link(source, to)
    }
}

// One asked for while the same is being placed, as an operator asks for what
// the worker is adding, waits for that one and is here already.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_asked_for_as_it_is_placed_is_here_once_it_is() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (began, mut begun) = tokio::sync::mpsc::unbounded_channel();
    let (go, wait) = std::sync::mpsc::channel();
    let gate = Gate {
        began,
        go: std::sync::Mutex::new(wait),
    };
    let first = tokio::spawn({
        let service = service.clone();
        async move {
            let made = service.cross_seed_by(candidate(), Mode::default(), Arc::new(gate));
            made.await
        }
    });
    begun.recv().await.unwrap();
    let mut waited = service.inner.holds.seams.placements_waited.subscribe();
    let second = tokio::spawn({
        let service = service.clone();
        async move { service.cross_seed(candidate(), Mode::default()).await }
    });
    waited.wait_for(|waited| *waited == 1).await.unwrap();
    drop(go);
    let added = first.await.unwrap().unwrap();
    let refused = second.await.unwrap().unwrap_err();
    assert_eq!(refused, CrossSeedRefusal::AlreadyHeld(added.job_id));
    assert!(service.torrent(added.job_id).await.is_some());
    service.stop().await;
}

// Removed with its files kept, and left there by its history, a cross-seed's
// folder never reads as one a placement left, whatever became of its mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_kept_without_its_torrent_has_no_mark() {
    let held = Held::new().await;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    assert!(!is_unfinished_output_dir(&Location::local(&dir)).unwrap());
    // As a process that died right after the torrent was stored leaves it.
    std::fs::write(dir.join(UNFINISHED_DIR_MARK), b"").unwrap();
    held.rig.service.remove(added.job_id, false).await.unwrap();
    assert_placed(&dir);
    assert!(!is_unfinished_output_dir(&Location::local(&dir)).unwrap());

    std::fs::write(dir.join(UNFINISHED_DIR_MARK), b"").unwrap();
    let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
        &held.rig.db,
        &Location::local(held.rig.dir.path()),
        &[],
        std::collections::BTreeSet::from([added.job_id]),
        false,
        weaver_server_composition::DuplicateIdentityOnDelete::Forget,
    )
    .await;
    outcome.unwrap();
    assert!(deleted.contains(&added.job_id));
    assert_placed(&dir);
    assert!(!is_unfinished_output_dir(&Location::local(&dir)).unwrap());
    held.rig.service.stop().await;
}

// The same of a removal that a start finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_kept_by_a_removal_finished_at_a_start_has_no_mark() {
    use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
    let held = Held::new().await;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    held.rig.service.stop().await;
    std::fs::write(dir.join(UNFINISHED_DIR_MARK), b"").unwrap();
    let db = held.rig.db.clone();
    db.mark_torrent_retiring(added.job_id, false).unwrap();
    let work = held.rig.dir.path().join("work");
    let finished =
        tokio::task::spawn_blocking(move || finish_retiring(&db, &Location::local(&work)));
    assert_eq!(finished.await.unwrap().unwrap().len(), 1);
    assert_placed(&dir);
    assert!(!is_unfinished_output_dir(&Location::local(&dir)).unwrap());
}
