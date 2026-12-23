// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent asked for as a cross-seed while one that may have its files is
// not ready: what is decided of it, and what it waits for.

use weaver_server_base::runtime::panic_trap::{Trap, boot_marks};

use super::*;
use crate::jobs::class::CrossSeedWait;
use weaver_server_torrents::torrents::service::cross_seed::CrossSeedAsked;

const FEED: CrossSeedAsker = CrossSeedAsker::feed(1);

async fn asked(service: &TorrentService, metainfo: Vec<u8>, reached: Reached) -> CrossSeedAsked {
    service
        .cross_seed_asked(metainfo, None, FEED, reached)
        .await
}

fn wait_of(asked: &CrossSeedAsked) -> Option<CrossSeedWait> {
    asked.came.as_ref().unwrap_err().wait()
}

// The files of the torrent held, whole, in another that has them too.
pub(super) async fn held_twice(held: &Held, a: &[u8], b: &[u8]) -> JobId {
    let service = &held.rig.service;
    let twin = metainfo("twin", &[("c.bin", a), ("d.bin", b)], PIECE, false);
    let source = service
        .add_opened(AddRequest {
            unpack: Some(false),
            ..request(AddSource::Metainfo(twin))
        })
        .await
        .unwrap();
    fetch_every_piece(service, source, &[a, b].concat()).await;
    source
}

// `held`'s torrents in a service started again, `away` of them not brought
// back until it is resumed.
async fn started_without(held: &Held, away: &[JobId]) -> TorrentService {
    let rig = &held.rig;
    let marks = rig.dir.path().join("marks");
    for &job_id in away {
        Trap::new(&marks, "test")
            .write(Some(job_id), "in its restore", None)
            .unwrap();
    }
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.park_crashed(boot_marks(&marks, |job| away.contains(&job)));
    again.open().await.unwrap();
    again
}

// One that lacks a piece decides nothing, names what is waited for, and is
// the source once it is whole, which those who wait are told.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_still_fetching_is_waited_for() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let service = &rig.service;
    let [a, b] = content();
    let source = service
        .add_opened(request(AddSource::Metainfo(held_metainfo())))
        .await
        .unwrap();
    let whole = [&a[..], &b[..]].concat();
    fetch_pieces(service, source, &whole, Some(&[0, 1, 2]), |_| {}).await;
    let candidate = renamed(&a, &b, false, None);
    let first = asked(service, candidate.clone(), Reached::default()).await;
    assert_eq!(wait_of(&first), Some(CrossSeedWait::SourceIncomplete));
    assert_eq!(first.waits_on, [source]);
    assert_eq!(first.reached, Reached::default());

    let mut ready = service.subscribe_ready();
    fetch_pieces(service, source, &whole, Some(&[3, 4, 5, 6]), |_| {}).await;
    while ready.recv().await.unwrap() != source {}
    let second = asked(service, candidate, first.reached).await;
    let Ok(CrossSeedOutcome::Added(added)) = second.came else {
        panic!("{:?}", second.came);
    };
    assert_eq!(added.source, source);
    service.stop().await;
}

// Of two torrents with the files, whichever is away, the other is the
// source. With both away nothing is decided, and with one resumed it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_is_away_is_passed_over_for_another() {
    let held = Held::new().await;
    let [a, b] = content();
    let sources = [held.source, held_twice(&held, &a, &b).await];
    held.rig.service.stop().await;
    let names = ["First", "Second", "Third"];
    let [first, second, third] =
        names.map(|name| metainfo(name, &[("1.bin", &a), ("2.bin", &b)], PIECE, false));
    for (candidate, away, there) in [
        (first, sources[0], sources[1]),
        (second, sources[1], sources[0]),
    ] {
        let service = started_without(&held, &[away]).await;
        let came = asked(&service, candidate, Reached::default()).await.came;
        let Ok(CrossSeedOutcome::Added(added)) = came else {
            panic!("{came:?}");
        };
        assert_eq!(added.source, there);
        // Out of the way of the next: it has the files too.
        service.remove(added.job_id, true).await.unwrap();
        service.resume(away).await.unwrap();
        service.stop().await;
    }

    let service = started_without(&held, &sources).await;
    let none = asked(&service, third.clone(), Reached::default()).await;
    assert_eq!(wait_of(&none), Some(CrossSeedWait::SourceHeld));
    let mut waits_on = none.waits_on;
    waits_on.sort();
    assert_eq!(waits_on, sources);
    service.resume(sources[0]).await.unwrap();
    let came = asked(&service, third, none.reached).await.came;
    let Ok(CrossSeedOutcome::Added(added)) = came else {
        panic!("{came:?}");
    };
    assert_eq!(added.source, sources[0]);
    service.stop().await;
}

// One away that may yet have the files outlasts the refusal of one that has
// not, and that refusal is not read from the disk again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_reached_is_kept_while_another_is_waited_for() {
    let held = Held::new().await;
    let [mut other, b] = content();
    other[0] ^= 1;
    let twin = held_twice(&held, &other, &b).await;
    held.rig.service.stop().await;
    let service = started_without(&held, &[held.source]).await;
    let [a, b] = content();
    let candidate = renamed(&a, &b, false, None);
    let first = asked(&service, candidate.clone(), Reached::default()).await;
    assert_eq!(wait_of(&first), Some(CrossSeedWait::SourceHeld));
    assert_eq!(first.waits_on, [held.source]);
    assert_eq!(first.reached.sources().collect::<Vec<_>>(), [twin]);

    // Read again it would now be proven, and be the source.
    let dir = PathBuf::from(service.torrent(twin).await.unwrap().storage_dir.unwrap());
    let path = dir.join("c.bin");
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, &a).unwrap();
    let file = std::fs::File::options().write(true).open(&path).unwrap();
    file.set_modified(modified).unwrap();
    drop(file);
    let second = asked(&service, candidate.clone(), first.reached.clone()).await;
    assert_eq!(wait_of(&second), Some(CrossSeedWait::SourceHeld));
    assert_eq!(second.reached, first.reached);
    let mut reached = first.reached;
    reached.forget(twin);
    let came = asked(&service, candidate, reached).await.came;
    let Ok(CrossSeedOutcome::Added(added)) = came else {
        panic!("{came:?}");
    };
    assert_eq!(added.source, twin);
    service.stop().await;
}
