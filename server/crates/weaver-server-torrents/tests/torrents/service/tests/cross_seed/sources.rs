// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A cross-seed that more than one torrent here may give the files of: one that
// cannot is passed over, and nothing is decided until all were looked at.

use super::waits::held_twice;
use super::*;
use crate::jobs::class::CrossSeedWait;
use weaver_server_torrents::torrents::service::cross_seed::Unseen;

// Hard links, but of the files under any of these the names are taken.
struct NoneOf(Vec<PathBuf>);

impl Links for NoneOf {
    fn clone_file(&self, _: &DiskFile, _: &Location) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }

    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
        if self.0.iter().any(|dir| source.starts_with(dir)) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        hard_link_exclusive(source, to)
    }
}

fn execute(db: &Database, sql: &'static str) {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(datastore.write_exec(), sql, &[] as &[SqlArg]).await
    })
    .unwrap();
}

// Whichever of two torrents cannot have its files linked, the other gives
// them; with neither, that is what is said, and nothing is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_whose_files_cannot_be_placed_is_passed_over() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let twin = held_twice(&held, &a, &b).await;
    let twin_dir = service.torrent(twin).await.unwrap().storage_dir.unwrap();
    let dirs = [held.dir.clone(), PathBuf::from(twin_dir)].map(|dir| dir.canonicalize().unwrap());
    let candidate = renamed(&a, &b, false, None);
    let by = |refused: Vec<PathBuf>| {
        service.cross_seed_by(
            candidate.clone(),
            Mode::default(),
            Arc::new(NoneOf(refused)),
        )
    };
    let refused = by(dirs.to_vec()).await.unwrap_err();
    assert!(
        matches!(
            refused,
            CrossSeedRefusal::NotPlaced {
                refusal: cross_place::Refusal::PathTaken { .. },
                more: false,
                ..
            }
        ),
        "{refused:?}"
    );
    assert!(!held.place().exists());
    for (refused, source) in [(0, twin), (1, held.source)] {
        let added = by(vec![dirs[refused].clone()]).await.unwrap();
        assert_eq!(added.source, source);
        service.remove(added.job_id, true).await.unwrap();
    }
    service.stop().await;
}

// One whose metainfo cannot be read just now is passed over too; alone, it is
// waited for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_cannot_be_read_now_is_passed_over() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let twin = held_twice(&held, &a, &b).await;
    let candidate = renamed(&a, &b, false, None);
    let unread = &service.inner.holds.seams.proof_unread;
    for (away, source) in [(held.source, twin), (twin, held.source)] {
        *unread.lock().unwrap() = Some(away);
        let added = service.cross_seed(candidate.clone(), Mode::default());
        let added = added.await.unwrap();
        assert_eq!(added.source, source);
        service.remove(added.job_id, true).await.unwrap();
    }
    service.remove(twin, true).await.unwrap();
    *unread.lock().unwrap() = Some(held.source);
    let asked = service
        .cross_seed_asked(candidate, None, CrossSeedAsker::feed(1), Reached::default())
        .await;
    assert_eq!(asked.came.unwrap_err().wait(), Some(CrossSeedWait::Store));
    assert_eq!(asked.waits_on, [held.source]);
    service.stop().await;
}

// With the files of the torrents here not all indexed, or one that has a file
// of the length not to be read, that none is alike is not said. Only the first
// passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_alike_is_said_once_all_were_seen() {
    let held = Held::new().await;
    let (service, db) = (&held.rig.service, &held.rig.db);
    let [a, b] = content();
    let candidate = || renamed(&a, &b, false, None);
    let refused = async || {
        let refused = service.cross_seed(candidate(), Mode::default()).await;
        let refused = refused.unwrap_err();
        (refused.wait(), refused)
    };
    // One that waits for a torrent waits for the index as well.
    let asked = async || {
        let asker = CrossSeedAsker::feed(1);
        let asked = service.cross_seed_asked(candidate(), None, asker, Reached::default());
        let asked = asked.await;
        (asked.waits_on, asked.waits_on_index)
    };
    execute(db, "UPDATE torrents SET total_length = NULL");
    *service.inner.holds.seams.proof_unread.lock().unwrap() = Some(held.source);
    assert_eq!(asked().await, (vec![held.source], true));
    *service.inner.holds.seams.proof_unread.lock().unwrap() = None;
    // As stored before there was an index.
    execute(db, "DELETE FROM torrent_file_lengths");
    execute(db, "UPDATE torrents SET total_length = NULL");
    assert_eq!(
        refused().await,
        (
            Some(CrossSeedWait::Indexing),
            CrossSeedRefusal::NotAllSeen(Unseen::Indexing)
        )
    );
    service.files_indexed();
    assert_eq!(
        refused().await,
        (None, CrossSeedRefusal::NothingAlike { more: false })
    );
    service.stop().await;

    let held = Held::new().await;
    let (service, db) = (&held.rig.service, &held.rig.db);
    execute(db, "UPDATE torrent_metainfo SET metainfo = x'00'");
    let refused = service.cross_seed(candidate(), Mode::default()).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused, CrossSeedRefusal::NotAllSeen(Unseen::Unread));
    // It never will: nothing is to wait for it.
    assert_eq!(refused.wait(), None);
    service.stop().await;
}
