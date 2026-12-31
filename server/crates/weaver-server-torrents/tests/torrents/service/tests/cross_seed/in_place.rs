// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds whose files are their source's where they are, as the disk makes
// no link: nothing is placed, no byte of the source's is written, and what is
// done to one of the two takes no file from the other.

use weaver_server_auth::auth::CallerScope;
use weaver_server_torrents::torrents::rename::RenameCode;
use weaver_server_torrents::torrents::service::cross_seed::CrossSeedStart;

use super::super::super::intake::Placement;
use super::super::landing::seen;
use super::partial::{lacking, with_one_more};
use super::shared_files::{refusal, text, tree};
use super::*;
use crate::jobs::class::CrossSeedWait;

// The content as `renamed` lists it.
fn as_renamed() -> Vec<u8> {
    let [a, b] = content();
    [b, a].concat()
}

// Each of its files is the source's: `x/two.bin` and `one.bin`.
fn names() -> BTreeMap<u32, String> {
    BTreeMap::from([(0, "sub/b.bin".to_owned()), (1, "a.bin".to_owned())])
}

impl Held {
    // The renamed torrent of the content, seeding from the files held.
    async fn over(&self) -> JobId {
        let before = tree(&self.dir);
        let (added, dir) = self.seeded(NO_LINKS, false).await;
        assert_eq!(added.link, LinkKind::InPlace);
        assert_eq!(added.start, CrossSeedStart::Seeds);
        assert_eq!(dir, self.dir);
        assert_eq!(tree(&self.dir), before);
        assert!(!self.place().exists());
        self.assert_over(added.job_id).await;
        added.job_id
    }

    async fn assert_over(&self, job_id: JobId) {
        self.assert_rows(job_id).await;
        self.assert_reads(job_id, &as_renamed()).await;
        self.assert_held_whole();
    }

    fn stored(&self, job_id: JobId) -> TorrentRecord {
        self.rig.db.get_torrent(job_id).unwrap().unwrap()
    }

    fn not_placed(&self, refusal: cross_place::Refusal) -> CrossSeedRefusal {
        CrossSeedRefusal::NotPlaced {
            source_job: self.source,
            refusal,
            more: false,
        }
    }

    fn link(&self, job_id: JobId) -> Option<LinkKind> {
        self.stored(job_id).cross_seed.unwrap().link
    }
}

// It is stored as one that seeds, of its source, with its source's names,
// and is so after a restart. No byte of its files is written, then or later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_in_place_places_nothing() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let job_id = held.over().await;
    let record = held.stored(job_id);
    assert!(record.seed_mode);
    assert_eq!(record.files_dir, None);
    assert_eq!(record.storage_dir, Some(text(&held.dir)));
    assert_eq!(
        record.cross_seed,
        Some(CrossSeed {
            source_kind: Some(CrossSeedSourceKind::Torrent),
            source: Some(held.source),
            usenet_source: None,
            link: Some(LinkKind::InPlace),
            origin: Some(CrossSeedOrigin::Operator),
            origin_id: None,
            linked_files: None,
        })
    );
    assert_eq!(held.rig.db.torrent_file_names(job_id).unwrap(), names());
    service.stop().await;

    let rig = &held.rig;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    view_once(&again, job_id, |view| {
        view.state == TorrentState::Seeding && view.have_bytes == 100_000
    })
    .await;
    let store = again.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();
    assert!(store.policy() == WritePolicy::Linked);
    let piece = Bytes::from(as_renamed()[..PIECE].to_vec());
    let refused = store.verified(0, &piece).unwrap_err();
    assert_eq!(
        refused.downcast_ref::<LinkedFault>(),
        Some(&LinkedFault::Write)
    );
    drop(store);
    let handle = handle_of(&again, job_id).await;
    let checked = tokio::task::spawn_blocking(move || handle.check_seeded(0))
        .await
        .unwrap();
    assert!(checked.unwrap().unwrap());
    again.stop().await;
    held.assert_held_whole();
}

// Removed with its files, it leaves every one of its source's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_in_place_removed_leaves_its_sources_files() {
    let held = Held::new().await;
    let before = tree(&held.dir);
    let job_id = held.over().await;
    held.remove(job_id).await;
    assert_eq!(tree(&held.dir), before);
    held.assert_reads(held.source, &content().concat()).await;
    held.remove(held.source).await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    held.rig.service.stop().await;
}

// Its source removed with its files leaves them to it: they are its own to
// delete from then on, after a restart too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_removed_hands_its_files_to_the_cross_seed_in_place() {
    for restarts in [false, true] {
        let held = Held::new().await;
        let job_id = held.over().await;
        held.remove(held.source).await;
        held.assert_over(job_id).await;
        let kept = held.stored(job_id).cross_seed.unwrap();
        assert_eq!((kept.source, kept.link), (None, Some(LinkKind::InPlace)));
        if restarts {
            held.rig.service.stop().await;
            let rig = &held.rig;
            let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
            reopen(&again).await;
            view_once(&again, job_id, |view| view.state == TorrentState::Seeding).await;
            again.remove(job_id, true).await.unwrap();
            again.stop().await;
        } else {
            held.remove(job_id).await;
            held.rig.service.stop().await;
        }
        assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    }
}

// Files that were there before its source came stay while either torrent
// lists them, in whichever order the two go, and go with the last. The
// entries of earlier ones that kept them stay, and keep none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_there_before_both_go_with_the_last_of_them() {
    for source_first in [true, false] {
        let held = Held::new().await;
        let service = &held.rig.service;
        let twin = held.twin().await;
        // Listed by a torrent again, with none here that made them.
        service.remove(held.source, false).await.unwrap();
        service.remove(twin, false).await.unwrap();
        held.assert_held_whole();
        let before = tree(&held.dir);
        let source = held.twin().await;
        check_every_piece(service, source).await;
        let (added, _) = held.seeded(NO_LINKS, false).await;
        assert_eq!((added.source, added.link), (source, LinkKind::InPlace));
        let mut pair = [source, added.job_id];
        if !source_first {
            pair.reverse();
        }
        held.remove(pair[0]).await;
        assert_eq!(tree(&held.dir), before);
        held.remove(pair[1]).await;
        assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
        for (at, entry) in [held.source, twin].into_iter().enumerate() {
            let refused = held.delete_entry_of(entry).await;
            assert!(refused.is_none(), "entry {at}: {refused:?}");
        }
        assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
        service.stop().await;
    }
}

// Every piece of one that is taken as had is read and found right. A piece
// is answered for once the torrent runs or is paused, so that is waited for.
async fn check_every_piece(service: &TorrentService, job_id: JobId) {
    let handle = handle_of(service, job_id).await;
    handle.wait_until_initialized().await.unwrap();
    tokio::task::spawn_blocking(move || {
        for piece in 0..7 {
            assert!(handle.check_seeded(piece).unwrap().unwrap());
        }
    })
    .await
    .unwrap();
}

// Three torrents list one file. It stays until the last of them goes, in
// whichever order they do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_three_torrents_list_goes_with_the_last() {
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let held = Held::new().await;
        let job_id = held.over().await;
        let twin = held.twin().await;
        let every = [
            (held.source, content().concat()),
            (job_id, as_renamed()),
            (twin, content().concat()),
        ];
        let last = order.len() - 1;
        for (at, gone) in order.into_iter().enumerate() {
            held.remove(every[gone].0).await;
            for left in &order[at + 1..] {
                let (other, whole) = &every[*left];
                held.assert_rows(*other).await;
                held.assert_reads(*other, whole).await;
            }
            if at < last {
                held.assert_held_whole();
            }
        }
        assert!(!held.dir.exists(), "{order:?} {:?}", tree(&held.dir));
        held.rig.service.stop().await;
    }
}

// One of the two removed with its files kept, and its entry in the history
// deleted with them later: what the other lists stays, whichever it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_deleted_with_its_files_leaves_those_of_the_other() {
    for source_goes in [true, false] {
        let held = Held::new().await;
        let job_id = held.over().await;
        let before = tree(&held.dir);
        let (goes, stays, whole) = match source_goes {
            true => (held.source, job_id, as_renamed()),
            false => (job_id, held.source, content().concat()),
        };
        held.rig.service.remove(goes, false).await.unwrap();
        assert!(held.delete_entry_of(goes).await.is_none());
        assert_eq!(tree(&held.dir), before);
        held.assert_rows(stays).await;
        held.assert_reads(stays, &whole).await;
        held.remove(stays).await;
        assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
        held.rig.service.stop().await;
    }
}

// A source with a file more than the cross-seed: that one goes with it, by
// its removal or by its history entry's, and the shared one is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_of_more_files_takes_only_those_the_cross_seed_does_not_list() {
    for by_entry in [false, true] {
        let held = Held::new().await;
        let [_, b] = content();
        let less = metainfo("Less", &[("x/two.bin", &b)], PIECE, false);
        let added = held
            .rig
            .service
            .cross_seed_by(less, Mode::default(), Arc::new(NO_LINKS))
            .await
            .unwrap();
        assert_eq!(added.link, LinkKind::InPlace);
        if by_entry {
            held.rig.service.remove(held.source, false).await.unwrap();
            assert!(held.delete_entry_of(held.source).await.is_none());
        } else {
            held.remove(held.source).await;
        }
        assert_eq!(files_under(&held.dir.join("sub")).len(), 1);
        assert!(!held.dir.join("a.bin").exists());
        held.assert_rows(added.job_id).await;
        held.assert_reads(added.job_id, &b).await;
        held.remove(added.job_id).await;
        assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
        held.rig.service.stop().await;
    }
}

// The cross-seed moves away with copies, which are its own: written to like
// any torrent's, and taken by its removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_in_place_moves_away_with_copies() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let job_id = held.over().await;
    let away = held.rig.dir.path().join("away");
    service.set_location(job_id, text(&away)).await.unwrap();
    held.assert_over(job_id).await;
    assert_eq!(files_under(&away).len(), 2);
    assert_eq!(held.link(job_id), Some(LinkKind::Copied));
    let store = service.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();
    assert!(store.policy() == WritePolicy::Writable);
    drop(store);
    held.assert_reads(held.source, &content().concat()).await;

    held.remove(job_id).await;
    assert_eq!(files_under(&away), Vec::<PathBuf>::new());
    held.assert_held_whole();
    held.remove(held.source).await;
    assert!(!held.dir.exists());
    service.stop().await;
}

// Its source moves away with copies: the cross-seed has the files where they
// were, to seed and to delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_moves_away_leaves_its_files_to_the_cross_seed_in_place() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let job_id = held.over().await;
    let away = held.rig.dir.path().join("away");
    service
        .set_location(held.source, text(&away))
        .await
        .unwrap();
    held.assert_rows(held.source).await;
    held.assert_reads(held.source, &content().concat()).await;
    held.assert_over(job_id).await;

    held.remove(held.source).await;
    assert_eq!(files_under(&away), Vec::<PathBuf>::new());
    held.assert_over(job_id).await;
    held.remove(job_id).await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    service.stop().await;
}

// No file of the two is renamed from under the other, by whichever rename of
// either. Alone, the cross-seed renames them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn neither_of_a_pair_in_place_renames_the_files() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let job_id = held.over().await;
    let before = tree(&held.dir);
    let shared = Some(RenameCode::SharedFile);
    for one in [held.source, job_id] {
        let renamed = service.rename_file(one, 0, "c.bin").await;
        assert_eq!(refusal(renamed), shared);
        let renamed = service.rename_folder(one, "sub", "bus").await;
        assert_eq!(refusal(renamed), shared);
        let renamed = service
            .rename_root_folder_as(CallerScope::Admin, one, "other")
            .await;
        assert_eq!(refusal(renamed), shared);
    }
    assert_eq!(tree(&held.dir), before);
    held.assert_over(job_id).await;

    held.remove(held.source).await;
    service.rename_file(job_id, 1, "c.bin").await.unwrap();
    assert!(held.dir.join("c.bin").is_file());
    held.assert_rows(job_id).await;
    held.assert_reads(job_id, &as_renamed()).await;
    held.remove(job_id).await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    service.stop().await;
}

// Its source's files are in a folder that is not a job's: they are read
// there, and no folder is made for the cross-seed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_in_place_of_files_in_a_folder_others_share() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let shelf = held.rig.dir.path().join("shelf");
    let [a, b] = content();
    std::fs::create_dir_all(&shelf).unwrap();
    std::fs::write(shelf.join("theirs.txt"), b"theirs").unwrap();
    let on_shelf = service
        .add_opened(AddRequest {
            unpack: Some(false),
            placement: Placement {
                save_path: Some(text(&shelf)),
                layout: Some(ContentLayout::NoSubfolder),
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
    fetch_every_piece(service, on_shelf, &content().concat()).await;
    assert_eq!(held.stored(on_shelf).files_dir, Some(text(&shelf)));
    held.remove(held.source).await;
    let (before, complete) = (tree(&shelf), held.rig.dir.path().join("complete"));
    let made = tree(&complete);

    let candidate = renamed(&a, &b, false, None);
    let added = service
        .cross_seed_by(candidate, Mode::default(), Arc::new(NO_LINKS))
        .await
        .unwrap();
    let job_id = added.job_id;
    assert_eq!((added.source, added.link), (on_shelf, LinkKind::InPlace));
    let record = held.stored(job_id);
    assert_eq!(record.files_dir, Some(text(&shelf)));
    assert_eq!(record.storage_dir, None);
    assert_eq!(tree(&complete), made);
    held.assert_rows(job_id).await;
    held.assert_reads(job_id, &as_renamed()).await;
    assert_eq!(tree(&shelf), before);

    held.remove(on_shelf).await;
    held.assert_reads(job_id, &as_renamed()).await;
    held.remove(job_id).await;
    assert_eq!(tree(&shelf), ["theirs.txt"]);
    service.stop().await;
}

// One that lacks a file takes a link: that file is its own, and is not made
// where its source's are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_cross_seed_with_no_link_is_refused() {
    let held = Held::new().await;
    let before = tree(&held.dir);
    let candidate = with_one_more("Partial", &lacking(), true, None);
    let refused = held.partly(candidate, NO_LINKS).await.unwrap_err();
    assert_eq!(refused, held.not_placed(cross_place::Refusal::NoLink));
    held.assert_nothing_added().await;
    assert_eq!(tree(&held.dir), before);
    held.rig.service.stop().await;
}

// As many links as a file may have are made of it already.
struct Full;

impl Links for Full {
    fn clone_file(&self, _: &DiskFile, _: &Location) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }

    fn hard_link(&self, _: &Location, _: &Location) -> io::Result<Linked> {
        Err(io::ErrorKind::TooManyLinks.into())
    }
}

// Linked wherever the disk makes a link of either kind, and in place only
// where it makes none, or no more of a file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_cross_seed_is_in_place_only_where_it_cannot_be_linked() {
    let clones = Mount {
        clones: true,
        hard_links: true,
    };
    let cases: [(Arc<dyn Links>, bool); 4] = [
        (Arc::new(clones), false),
        (Arc::new(HARD_LINKS), false),
        (Arc::new(NO_LINKS), true),
        (Arc::new(Full), true),
    ];
    let held = Held::new().await;
    let service = &held.rig.service;
    let before = tree(&held.dir);
    let [a, b] = content();
    for (links, in_place) in cases {
        let candidate = renamed(&a, &b, false, None);
        let added = service.cross_seed_by(candidate, Mode::default(), links);
        let added = added.await.unwrap();
        assert_eq!(added.link == LinkKind::InPlace, in_place);
        assert_eq!(held.link(added.job_id), Some(added.link));
        assert_eq!(held.place().exists(), !in_place);
        assert_eq!(tree(&held.dir), before);
        held.remove(added.job_id).await;
        assert!(!held.place().exists());
    }
    service.stop().await;
}

// Its source is whole and could not move to its save folder, so it has still
// to: its files are not to stay where they are, and one in place of them is
// refused, to be asked for again. It is added once they are where they stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_in_place_waits_for_one_that_is_to_move() {
    // The source downloads in a folder of its own, and a file is where the
    // folder it is saved under goes.
    let mut usual = PathBuf::new();
    let mut held = Held::with(|settings| {
        usual = settings.complete_dir.clone();
        let kept = usual.with_file_name("kept");
        std::fs::write(&kept, b"in the way").unwrap();
        settings.torrent.incomplete_dir = Some(usual.with_file_name("incomplete"));
        settings.complete_dir = kept;
    })
    .await;
    let service = held.rig.service.clone();
    let kept = held.rig.dir.path().join("kept");
    let observed = seen(&service, held.source, |source| source.move_failed.is_some()).await;
    assert!(
        matches!(observed.move_failed, Some(ActionError::Invalid(_))),
        "{observed:?}"
    );
    let owes = held.stored(held.source);
    assert!(owes.completed_at_ms.is_some(), "it is complete");
    assert_eq!(owes.move_to, Some(text(&kept.join("tv"))));
    assert_eq!(owes.storage_dir, Some(text(&held.dir)));
    // Cross-seeds go where nothing is in the way: only the source's move is
    // left to refuse one.
    let mut settings = service.settings();
    settings.complete_dir = usual.clone();
    service.set_settings(settings).await;
    let placed = usual.join("tv").join("cross-seed");

    let [a, b] = content();
    let refused = held.refused(renamed(&a, &b, false, None), NO_LINKS).await;
    assert_eq!(refused, held.not_placed(cross_place::Refusal::SourceClosed));
    assert_eq!(refused.wait(), Some(CrossSeedWait::SourceUnread));
    held.assert_nothing_added().await;
    assert!(!placed.exists());

    // Over once it returns, its row written.
    std::fs::remove_file(&kept).unwrap();
    service
        .set_location(held.source, text(&kept.join("tv")))
        .await
        .unwrap();
    let landed = held.stored(held.source);
    let left = std::mem::replace(&mut held.dir, kept.join("tv").join("held"));
    assert_eq!(landed.move_to, None);
    assert_eq!(landed.storage_dir, Some(text(&held.dir)));
    assert!(!left.exists());
    held.over().await;
    assert!(!placed.exists());
    service.stop().await;
}

// Met only as another of the same is written, it is here already, and what
// changes the torrents next is not held up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_add_in_place_that_meets_the_same_as_it_is_written_ends() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let job_id = held.over().await;
    let [a, b] = content();
    let seams = &service.inner.holds.seams;
    seams.duplicate_unseen.store(true, Ordering::SeqCst);
    let refused = held.refused(renamed(&a, &b, false, None), NO_LINKS).await;
    assert_eq!(refused, CrossSeedRefusal::AlreadyHeld(job_id));
    assert!(!seams.duplicate_unseen.load(Ordering::SeqCst));
    service.pause(held.source).await.unwrap();
    held.remove(job_id).await;
    held.assert_held_whole();
    service.stop().await;
}

// One in place is no source, whole and checked as it is: a third torrent of
// the files waits for the torrent whose they are, and is made of that one.
// With that one gone none is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_in_place_is_no_source_of_another() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let job_id = held.over().await;
    check_every_piece(service, job_id).await;
    let before = tree(&held.dir);
    let [a, b] = content();
    let third = |name| metainfo(name, &[("1.bin", &a), ("2.bin", &b)], PIECE, false);

    let unread = &service.inner.holds.seams.proof_unread;
    *unread.lock().unwrap() = Some(held.source);
    let refused = held.refused(third("Third"), NO_LINKS).await;
    assert_eq!(refused.wait(), Some(CrossSeedWait::Store));
    let here = async || {
        let live = service.inner.live.lock().await;
        live.keys().copied().collect::<BTreeSet<_>>()
    };
    assert_eq!(here().await, BTreeSet::from([held.source, job_id]));

    *unread.lock().unwrap() = None;
    let added = service
        .cross_seed_by(third("Third"), Mode::default(), Arc::new(NO_LINKS))
        .await
        .unwrap();
    assert_eq!((added.source, added.link), (held.source, LinkKind::InPlace));
    let placed = held.stored(added.job_id).cross_seed.unwrap();
    assert_eq!(placed.source, Some(held.source));
    assert_eq!(tree(&held.dir), before);

    held.remove(added.job_id).await;
    held.remove(held.source).await;
    assert_eq!(
        held.refused(third("Fourth"), NO_LINKS).await,
        CrossSeedRefusal::NotProven {
            source_job: job_id,
            refusal: prover::Refusal::Unproven,
            more: false,
        }
    );
    assert_eq!(here().await, BTreeSet::from([job_id]));
    assert_eq!(tree(&held.dir), before);
    service.stop().await;
}
