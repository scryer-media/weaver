// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A source whose download ends, or begins again, while the torrents held are
// looked through for it: those that ended and those that did not are looked
// for apart, and it is among the one or the other.

use weaver_server_torrent_store::torrents::snapshot::BetweenReads;

use super::*;

// The torrent held, every piece of it here and its completion not written:
// nothing the service settles writes it. Its database is a file, so a write
// commits while a read's snapshot is open.
async fn held_uncompleted() -> Held {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(&dir.path().join("weaver.db")).unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    let routes = Arc::new(FakeRoutes::default());
    let service = service_on(&db, dir.path(), &routes, job_env(), set_clock());
    on_loopback_as(&routes, LegKind::Ladder);
    service.open().await.unwrap();
    let source = service
        .add_opened(AddRequest {
            unpack: Some(false),
            ..request(AddSource::Metainfo(held_metainfo()))
        })
        .await
        .unwrap();
    unsettled(&service).await;
    fetch_every_piece(&service, source, &content().concat()).await;
    let held_in = service.torrent(source).await.unwrap().storage_dir;
    Held {
        dir: PathBuf::from(held_in.unwrap()),
        source,
        rig: Rig {
            service,
            routes,
            db,
            dir,
        },
    }
}

fn completed(held: &Held) -> Option<i64> {
    let stored = held.rig.db.get_torrent(held.source).unwrap().unwrap();
    stored.completed_at_ms
}

// The content held asked for as a cross-seed, `change` committed between the
// look for those that ended and the one for those that did not.
async fn asked_meeting(
    held: &Held,
    change: impl FnOnce(&Database, JobId) + Send + 'static,
) -> Result<CrossSeedOutcome, CrossSeedRefusal> {
    let service = &held.rig.service;
    let (between, meeting) = BetweenReads::meeting();
    *locked(&service.inner.holds.seams.lookup_meets) = between;
    let (db, source) = (held.rig.db.clone(), held.source);
    let met = std::thread::spawn(move || meeting.act(|| change(&db, source)));
    let [a, b] = content();
    let came = asked_for(
        service,
        renamed(&a, &b, true, None),
        CrossSeedAsker::feed(1),
    )
    .await;
    // Not met by an ask that ended before its lookup: the other side is told.
    drop(std::mem::take(&mut *locked(
        &service.inner.holds.seams.lookup_meets,
    )));
    assert!(met.join().unwrap(), "met between the walks: {came:?}");
    came
}

fn assert_added_from(held: &Held, came: Result<CrossSeedOutcome, CrossSeedRefusal>) {
    let Ok(CrossSeedOutcome::Added(added)) = came else {
        panic!("{came:?}");
    };
    assert_eq!(added.source, held.source);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_completes_as_it_is_looked_up_is_found() {
    let held = held_uncompleted().await;
    assert_eq!(completed(&held), None);

    let came = asked_meeting(&held, |db, source| {
        assert!(db.set_torrent_completed(source, EPOCH_MS, 1).unwrap());
    })
    .await;

    assert_eq!(completed(&held), Some(EPOCH_MS));
    assert_added_from(&held, came);
    held.rig.service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_reopens_as_it_is_looked_up_is_found() {
    let held = held_uncompleted().await;
    let db = &held.rig.db;
    assert!(db.set_torrent_completed(held.source, EPOCH_MS, 1).unwrap());

    let came = asked_meeting(&held, |db, source| {
        let reopened = db.set_torrent_levels_and_completion(source, &[], None, 1, true);
        assert!(reopened.unwrap());
    })
    .await;

    assert_eq!(completed(&held), None);
    assert_added_from(&held, came);
    held.rig.service.stop().await;
}
