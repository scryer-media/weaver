// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Two torrents at one save path with one file name: neither writes over what
// the other lists, so what one seeds stays what its hashes say.

use std::sync::atomic::Ordering;

use weaver_server_disk::operations::disk::reader::SOLID_READERS;
use weaver_server_torrent_store::torrents::listed::ListersUnknown;

use super::super::super::intake::Placement;
use super::partial::{lacking, store_of};
use super::reader::Reader;
use super::shared_files::{forget_paths, text, tree};
use super::*;
use crate::torrents::intake::Heard;

// Other content of the same lengths under the same names.
fn rival_content() -> [Vec<u8>; 2] {
    [bytes(60_000, 3), bytes(40_000, 5)]
}

fn rival() -> Vec<u8> {
    let [a, b] = rival_content();
    metainfo("held", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, false)
}

// The content held with one more file, in pieces of `piece`.
fn with_extra(piece: usize) -> Vec<u8> {
    let [a, b] = content();
    let files: &[(&str, &[u8])] = &[("a.bin", &a), ("sub/b.bin", &b), ("y/new.bin", &lacking())];
    metainfo("held", files, piece, true)
}

// A piece handed to the torrent's store as a session's fetch of it is.
async fn write(
    service: &TorrentService,
    job_id: JobId,
    piece: u32,
    bytes: Vec<u8>,
) -> anyhow::Result<()> {
    let store = store_of(service, job_id).await;
    tokio::task::spawn_blocking(move || store.verified(piece, &Bytes::from(bytes)))
        .await
        .unwrap()
}

fn piece_of(whole: &[u8], piece: usize) -> Vec<u8> {
    whole.chunks(PIECE).nth(piece).unwrap().to_vec()
}

fn listed_by(error: &anyhow::Error) -> Option<JobId> {
    match LinkedFault::of(error) {
        Some(LinkedFault::ListedByAnother { other }) => Some(other),
        Some(LinkedFault::Write | LinkedFault::Changed { .. }) | None => None,
    }
}

// It stands stopped, typed, for a file `other` lists.
async fn stopped_for(service: &TorrentService, job_id: JobId, other: JobId) -> TorrentView {
    let reason = Stated::Linked(LinkedFault::ListedByAnother { other });
    view_once(service, job_id, |view| {
        view.state == TorrentState::Stopped
            && matches!(
                (view.stated, reason),
                (Some(Stated::Linked(seen)), Stated::Linked(due)) if seen == due
            )
    })
    .await
}

// What a peer of the torrent is sent for each piece it asks for, or None
// for one the torrent refused or hung up over.
async fn sent(
    service: &TorrentService,
    job_id: JobId,
    hash: [u8; 20],
    pieces: &[(u32, usize)],
) -> Vec<Option<Vec<u8>>> {
    let addr = session_of(service, job_id).await.listen_addr().unwrap();
    let mut peer = None;
    let mut sent = Vec::new();
    for (piece, len) in pieces {
        if peer.is_none() {
            peer = Some(Reader::of(addr, hash).await);
        }
        let bytes = peer.as_mut().unwrap().piece(*piece, *len).await;
        if bytes.is_none() {
            peer = None;
        }
        sent.push(bytes);
    }
    sent
}

// Every piece of `whole` as a peer of the torrent is sent it.
async fn assert_serves(service: &TorrentService, job_id: JobId, metainfo: &[u8], whole: &[u8]) {
    let pieces: Vec<(u32, usize)> = whole
        .chunks(PIECE)
        .enumerate()
        .map(|(piece, bytes)| (piece as u32, bytes.len()))
        .collect();
    let sent = sent(service, job_id, hash_of(metainfo), &pieces).await;
    for (piece, sent) in sent.into_iter().enumerate() {
        assert!(sent == Some(piece_of(whole, piece)), "piece {piece}");
    }
}

// The torrent that seeds goes on sending what its hashes say while another
// of other content is at its path: added, checked again, and started again
// with it. That one stops, typed, names the first, and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_stops_before_it_writes_what_another_seeds() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let whole = content().concat();
    let before = tree(&held.dir);
    // Its session finds what it has.
    service.recheck(held.source).await.unwrap();
    assert_serves(service, held.source, &held_metainfo(), &whole).await;
    let job_id = held.placed(rival(), false).await;
    let view = stopped_for(service, job_id, held.source).await;
    assert!(view.detail_words().unwrap().contains("\"held\""));
    held.assert_held_whole();
    assert_serves(service, held.source, &held_metainfo(), &whole).await;

    let refused = write(service, job_id, 0, piece_of(&rival_content().concat(), 0)).await;
    assert_eq!(listed_by(&refused.unwrap_err()), Some(held.source));

    service.recheck(job_id).await.unwrap();
    service.resume(job_id).await.unwrap();
    stopped_for(service, job_id, held.source).await;
    held.assert_held_whole();
    assert_serves(service, held.source, &held_metainfo(), &whole).await;
    service.stop().await;

    let rig = &held.rig;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    stopped_for(&again, job_id, held.source).await;
    assert_serves(&again, held.source, &held_metainfo(), &whole).await;
    again.stop().await;
    held.assert_held_whole();
    assert_eq!(tree(&held.dir), before);
}

// Every read of the torrent's files waits while this is held, so no check of
// them ends.
async fn reads_held(service: &TorrentService, job_id: JobId) -> tokio::sync::OwnedSemaphorePermit {
    let turns = Arc::clone(store_of(service, job_id).await.read_turns().semaphore());
    turns
        .acquire_many_owned(SOLID_READERS as u32)
        .await
        .unwrap()
}

// The torrent's published row once `holds` of it, read again at each publish
// and with none made here.
async fn row_once(
    service: &TorrentService,
    job_id: JobId,
    holds: impl Fn(&TorrentView) -> bool,
) -> TorrentView {
    let mut changes = service.snapshot().subscribe();
    loop {
        changes.borrow_and_update();
        if let Some(row) = service.snapshot().row(job_id)
            && holds(&row.view)
        {
            return row.view.clone();
        }
        changes.changed().await.unwrap();
    }
}

// The torrent asked to be paused, or stopped for good, as `intent` says.
async fn set_aside(service: &TorrentService, job_id: JobId, intent: TorrentIntent) {
    service.pause(job_id).await.unwrap();
    service.set_intent(job_id, intent).await.unwrap();
    service.publish().await;
}

// A paused or stopped torrent rechecked shows the check while it runs and
// is paused or stopped again once it ends, with the pieces it found
// (qBittorrent `TorrentImpl::forceRecheck`, which starts a stopped torrent
// until its files are checked).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recheck_of_a_torrent_set_aside_shows_until_it_ends() {
    for (intent, aside) in [
        (TorrentIntent::Paused, TorrentState::Paused),
        (TorrentIntent::Stopped, TorrentState::Stopped),
    ] {
        let held = bound(|_| {}).await;
        let service = &held.rig.service;
        let job_id = held.source;
        set_aside(service, job_id, intent).await;
        let before = service.torrent(job_id).await.unwrap();
        assert_eq!(before.state, aside);

        let reads = reads_held(service, job_id).await;
        let mut judged = service.inner.checks_judged.subscribe();
        let at = *judged.borrow_and_update();
        service.recheck(job_id).await.unwrap();
        let handle = handle_of(service, job_id).await;
        assert!(handle.wait_until_checking_pieces().await);
        service.publish().await;
        let row = service.snapshot().row(job_id).unwrap();
        assert_eq!(row.view.state, TorrentState::CheckingFiles, "{intent:?}");

        drop(reads);
        judged.wait_for(|judged| *judged > at).await.unwrap();
        let row = service.snapshot().row(job_id).unwrap();
        assert_eq!(row.view.state, aside);
        assert_eq!(row.view.have_bytes, before.total_bytes);
        assert!(handle.is_paused());
        service.stop().await;
    }
}

// A second recheck asked for once the first one's check ended, before that
// end was judged: the torrent shows the check until the second is judged,
// and nothing is judged of the pieces the second let go of.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recheck_asked_for_again_before_its_end_is_judged_shows_until_the_last_ends() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let job_id = held.source;
    set_aside(service, job_id, TorrentIntent::Paused).await;
    let before = service.torrent(job_id).await.unwrap();
    assert_eq!(before.state, TorrentState::Paused);
    let handle = handle_of(service, job_id).await;

    let mut judged = service.inner.checks_judged.subscribe();
    let at = *judged.borrow_and_update();
    let (ended, has_ended) = tokio::sync::oneshot::channel();
    let (judge, may_judge) = tokio::sync::oneshot::channel();
    service.inner.holds.judge.set(ended, may_judge);
    service.recheck(job_id).await.unwrap();
    has_ended.await.unwrap();
    // Its pieces are read, and it is not judged yet.
    assert!(handle.is_checked());
    let view = service.torrent(job_id).await.unwrap();
    assert_eq!(view.state, TorrentState::CheckingFiles);

    let reads = reads_held(service, job_id).await;
    service.recheck(job_id).await.unwrap();
    assert!(handle.wait_until_checking_pieces().await);
    judge.send(()).unwrap();
    judged.wait_for(|judged| *judged > at).await.unwrap();
    let view = service.torrent(job_id).await.unwrap();
    assert_eq!(view.state, TorrentState::CheckingFiles);
    assert_eq!(view.completed_at_ms, before.completed_at_ms);

    drop(reads);
    judged.wait_for(|judged| *judged > at + 1).await.unwrap();
    let view = service.torrent(job_id).await.unwrap();
    assert_eq!(view.state, TorrentState::Paused);
    assert_eq!(view.have_bytes, before.total_bytes);
    assert_eq!(view.completed_at_ms, before.completed_at_ms);
    service.stop().await;
}

// The row goes from the start of a check to the check itself as the check
// does, with no publish asked for and no tick between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_past_its_saved_state_is_published() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let job_id = held.source;
    set_aside(service, job_id, TorrentIntent::Paused).await;
    let tick = service.hold_tick().await;
    let reads = reads_held(service, job_id).await;
    service.recheck(job_id).await.unwrap();
    row_once(service, job_id, |view| {
        view.state == TorrentState::CheckingFiles
    })
    .await;
    drop((reads, tick));
    service.stop().await;
}

// A pause or a stop asked for while a recheck runs is shown at once, the
// check going on (qBittorrent `TorrentImpl::stop` ends the recheck's stop
// condition).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_set_aside_during_its_recheck_no_longer_shows_it() {
    for (intent, aside) in [
        (TorrentIntent::Paused, TorrentState::Paused),
        (TorrentIntent::Stopped, TorrentState::Stopped),
    ] {
        let held = bound(|_| {}).await;
        let service = &held.rig.service;
        let job_id = held.source;
        set_aside(service, job_id, TorrentIntent::Paused).await;
        let reads = reads_held(service, job_id).await;
        service.recheck(job_id).await.unwrap();
        let handle = handle_of(service, job_id).await;
        assert!(handle.wait_until_checking_pieces().await);
        let checking = service.torrent(job_id).await.unwrap();
        assert_eq!(checking.state, TorrentState::CheckingFiles);

        service.set_intent(job_id, intent).await.unwrap();
        let view = service.torrent(job_id).await.unwrap();
        assert_eq!(view.state, aside);
        assert!(
            matches!(
                handle.stats().state,
                weaver_torrent::TorrentStatsState::Initializing { checking: true, .. }
            ),
            "its check goes on"
        );
        drop(reads);
        service.stop().await;
    }
}

// A check asked for that ends in the stop is shown as it ends: the row that
// showed it checking shows it stopped, and for what, with no tick between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recheck_that_stops_a_torrent_shows_it_as_it_ends() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let job_id = held.placed(rival(), false).await;
    stopped_for(service, job_id, held.source).await;

    let reads = reads_held(service, job_id).await;
    let mut judged = service.inner.checks_judged.subscribe();
    let before = *judged.borrow_and_update();
    service.recheck(job_id).await.unwrap();
    let row = row_once(service, job_id, |view| {
        view.state == TorrentState::CheckingFiles
    })
    .await;
    assert_eq!(row.stated, None);

    drop(reads);
    judged.wait_for(|judged| *judged > before).await.unwrap();
    let row = service.snapshot().row(job_id).unwrap();
    assert_eq!(row.view.state, TorrentState::Stopped);
    assert_eq!(
        row.view.stated,
        Some(Stated::Linked(LinkedFault::ListedByAnother {
            other: held.source
        }))
    );
    service.stop().await;
    held.assert_held_whole();
}

// A file still to be made is another's too: the one that comes to its path
// writes none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_another_has_still_to_make_is_not_written() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let shelf = held.rig.dir.path().join("shelf");
    let mut added = Vec::new();
    for bytes in [content(), rival_content()] {
        let [a, b] = bytes;
        let job_id = service
            .add_opened(AddRequest {
                unpack: Some(false),
                placement: Placement {
                    save_path: Some(text(&shelf)),
                    ..Placement::default()
                },
                ..request(AddSource::Metainfo(metainfo(
                    "shelved",
                    &[("a.bin", &a), ("sub/b.bin", &b)],
                    PIECE,
                    true,
                )))
            })
            .await
            .unwrap();
        added.push(job_id);
    }
    let refused = write(service, added[1], 0, piece_of(&rival_content().concat(), 0)).await;
    assert_eq!(listed_by(&refused.unwrap_err()), Some(added[0]));
    assert!(files_under(&shelf).is_empty(), "{:?}", tree(&shelf));
    service.stop().await;
}

// One of other content moved to where the torrent held has files of the same
// names goes to a folder of its own beside them, and is not stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_moved_to_where_another_lists_its_names_goes_beside_them() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let shelf = held.rig.dir.path().join("shelf");
    let job_id = service
        .add_opened(AddRequest {
            unpack: Some(false),
            placement: Placement {
                save_path: Some(text(&shelf)),
                layout: Some(ContentLayout::Original),
                ..Placement::default()
            },
            ..request(AddSource::Metainfo(rival()))
        })
        .await
        .unwrap();
    let whole = rival_content().concat();
    fetch_every_piece(service, job_id, &whole).await;

    let to = text(held.dir.parent().unwrap());
    service.set_location(job_id, to).await.unwrap();
    let view = service.torrent(job_id).await.unwrap();
    assert_ne!(view.storage_dir, Some(text(&held.dir)));
    assert!(view.stated.is_none(), "{:?}", view.stated);
    held.assert_reads(job_id, &whole).await;
    held.assert_held_whole();
    service.stop().await;
}

// Two added at once at one path, each writing as soon as it is there: at
// least one of them sees the other and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_added_at_once_at_one_path_one_writes_nothing() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let shelf = held.rig.dir.path().join("shelf");
    let come = |bytes: [Vec<u8>; 2]| {
        let shelf = text(&shelf);
        async move {
            let [a, b] = &bytes;
            let job_id = service
                .add_opened(AddRequest {
                    unpack: Some(false),
                    placement: Placement {
                        save_path: Some(shelf),
                        ..Placement::default()
                    },
                    ..request(AddSource::Metainfo(metainfo(
                        "shelved",
                        &[("a.bin", a), ("sub/b.bin", b)],
                        PIECE,
                        true,
                    )))
                })
                .await
                .unwrap();
            let whole = bytes.concat();
            write(service, job_id, 0, piece_of(&whole, 0)).await
        }
    };
    let (one, other) = tokio::join!(come(content()), come(rival_content()));
    let refused: Vec<_> = [&one, &other]
        .into_iter()
        .filter_map(|written| written.as_ref().err())
        .collect();
    assert!(!refused.is_empty());
    for error in &refused {
        assert!(listed_by(error).is_some(), "{error:#}");
    }
    // What is there is of the one that wrote, alone.
    let mut there = std::fs::read(shelf.join("shelved/a.bin")).unwrap_or_default();
    there.truncate(PIECE);
    let first = |bytes: [Vec<u8>; 2]| piece_of(&bytes.concat(), 0);
    match (one, other) {
        (Ok(()), Err(_)) => assert!(there == first(content())),
        (Err(_), Ok(())) => assert!(there == first(rival_content())),
        (Err(_), Err(_)) => assert!(there.is_empty()),
        (Ok(()), Ok(())) => unreachable!("one was refused"),
    }
    service.stop().await;
}

// One of the same content, whole where it is, as another tool adds a
// cross-seed at the save path: it writes nothing, is not stopped, and seeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_the_same_content_seeds_beside_the_first() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let written = || {
        let of = |file| std::fs::metadata(held.dir.join(file)).unwrap();
        ["a.bin", "sub/b.bin"].map(|file| of(file).modified().unwrap())
    };
    let before = written();
    let [a, b] = content();
    let twin = metainfo("held", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, true);
    let job_id = held.placed(twin.clone(), false).await;
    let view = view_once(service, job_id, |view| {
        view.state == TorrentState::Seeding && view.have_bytes == 100_000
    })
    .await;
    assert_eq!((view.stated, view.detail), (None, None));
    assert_serves(service, job_id, &twin, &content().concat()).await;
    assert_eq!(written(), before);
    service.stop().await;
}

// The same with a file of its own it lacks: it fetches that one, and is not
// stopped, when no piece of it is in a file the first lists too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_that_lacks_a_file_of_its_own_fetches_it_beside_the_first() {
    const SMALL: usize = 1_000;
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let job_id = held.placed(with_extra(SMALL), false).await;
    let whole = [content().concat(), lacking()].concat();
    fetch_pieces(service, job_id, &whole, Some(&[100, 101]), |_| {}).await;
    assert_eq!(store_of(service, job_id).await.count(), 102);
    let view = view_once(service, job_id, |view| view.state == TorrentState::Seeding).await;
    assert_eq!((view.stated, view.detail), (None, None));
    assert_eq!(
        std::fs::read(held.dir.join("y/new.bin")).unwrap(),
        lacking()
    );
    held.assert_held_whole();
    service.stop().await;
}

// When a piece of it is in both, that piece cannot be fetched without
// writing the first one's file: it stops, as one linked in part does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_whose_lacking_piece_is_in_a_shared_file_too_stops() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let job_id = held.placed(with_extra(PIECE), false).await;
    stopped_for(service, job_id, held.source).await;
    assert!(!held.dir.join("y/new.bin").exists());
    held.assert_held_whole();
    service.stop().await;
}

// Who else lists the files is asked once for all of a run's writes, and
// again after a check of every piece began.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_else_lists_the_files_is_asked_once_a_run() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let asked = Arc::clone(&service.inner.holds.seams.listers_asked);
    assert_eq!(asked.load(Ordering::Acquire), 1);
    let whole = content().concat();
    for piece in [0, 1, 2] {
        write(service, held.source, piece as u32, piece_of(&whole, piece))
            .await
            .unwrap();
    }
    assert_eq!(asked.load(Ordering::Acquire), 1);
    let store = store_of(service, held.source).await;
    tokio::task::spawn_blocking(move || store.checking().unwrap())
        .await
        .unwrap();
    for piece in [0, 1, 2] {
        write(service, held.source, piece as u32, piece_of(&whole, piece))
            .await
            .unwrap();
    }
    assert_eq!(asked.load(Ordering::Acquire), 2);
    service.stop().await;
}

// The source of one in place writes the files the two have. What it writes
// there is sent by the other only once it passed that one's own check: a
// piece written wrong is sent to no peer, and is again once it is right.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_source_writes_is_checked_before_the_one_in_place_sends_it() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let [a, b] = content();
    let (added, _) = held.seeded(NO_LINKS, false).await;
    assert_eq!(added.link, LinkKind::InPlace);
    let over = renamed(&a, &b, false, None);
    let as_renamed = [b, a].concat();
    assert_serves(service, added.job_id, &over, &as_renamed).await;

    // The source's first piece is the start of `a.bin`, which is in the
    // other's third and fourth.
    let mut wrong = piece_of(&content().concat(), 0);
    for byte in &mut wrong {
        *byte ^= 1;
    }
    write(service, held.source, 0, wrong).await.unwrap();
    let hash = hash_of(&over);
    let sends = sent(service, added.job_id, hash, &[(2, PIECE), (0, PIECE)]).await;
    assert!(sends[0].is_none(), "a piece written wrong was sent");
    assert!(sends[1] == Some(piece_of(&as_renamed, 0)));

    write(service, held.source, 0, piece_of(&content().concat(), 0))
        .await
        .unwrap();
    assert_serves(service, added.job_id, &over, &as_renamed).await;
    held.assert_held_whole();
    service.stop().await;
}

// While it is not known who else lists its files a torrent writes nothing
// and is not stopped. It goes on by itself once that is known.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_doubt_of_who_else_lists_the_files_holds_the_writes_until_it_ends() {
    let held = bound(|_| {}).await;
    let service = &held.rig.service;
    let [a, b] = rival_content();
    let alone = metainfo("alone", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, true);
    let job_id = service
        .add_opened(AddRequest {
            unpack: Some(false),
            ..request(AddSource::Metainfo(alone))
        })
        .await
        .unwrap();
    // The torrent held is one whose paths the index has yet to be given.
    forget_paths(&held.rig.db, held.source).await;
    let first = piece_of(&rival_content().concat(), 0);
    let refused = write(service, job_id, 0, first.clone()).await.unwrap_err();
    assert!(ListersUnknown::is_in(&refused), "{refused:#}");
    assert!(weaver_torrent::storage::write_refused(&refused));
    assert_eq!(LinkedFault::of(&refused), None);
    service.inner.signal.heard(job_id, Heard::Unsure);
    service.tick().await;
    assert!(ListersUnknown::is_in(
        &write(service, job_id, 0, first.clone()).await.unwrap_err()
    ));
    crate::operations::recovery::index_torrent_paths(held.rig.db.clone()).await;
    service.tick().await;
    write(service, job_id, 0, first).await.unwrap();
    assert_ne!(
        service.torrent(job_id).await.unwrap().state,
        TorrentState::Stopped
    );
    service.stop().await;
}
