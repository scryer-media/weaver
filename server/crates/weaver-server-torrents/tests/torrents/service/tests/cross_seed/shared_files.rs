// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Two torrents that list the same files on disk, the second added where the
// first one's are: nothing done to one takes a file from the other.

use weaver_server_auth::auth::CallerScope;
use weaver_server_torrent_store::torrents::file_paths::TorrentFilePathsQueries;
use weaver_server_torrents::torrents::rename::RenameCode;

use super::super::super::intake::Placement;
use super::super::completion::{archive, history_row};
use super::partial::{lacking, with_one_more};
use super::*;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::jobs::error::{FilesUnsettled, SchedulerError};

pub(super) fn text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

pub(super) fn refusal(result: Result<(), ActionError>) -> Option<RenameCode> {
    match result {
        Err(ActionError::Rename(refusal)) => Some(refusal.code),
        _ => None,
    }
}

// Each entry of `dir`, folders and markers too, relative to it, sorted.
pub(super) fn tree(dir: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            let name = path.strip_prefix(root).unwrap().components();
            let name: Vec<_> = name
                .map(|part| part.as_os_str().to_string_lossy())
                .collect();
            out.push(name.join("/"));
            if path.is_dir() {
                walk(root, &path, out);
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

impl Held {
    // The torrent `metainfo` added over the files of the one held, as a tool
    // beside Weaver adds it: at its save path, every file taken as there.
    async fn in_place(&self, metainfo: Vec<u8>) -> JobId {
        self.placed(metainfo, true).await
    }

    pub(super) async fn placed(&self, metainfo: Vec<u8>, seed_mode: bool) -> JobId {
        self.laid(metainfo, seed_mode, ContentLayout::Original)
            .await
    }

    async fn laid(&self, metainfo: Vec<u8>, seed_mode: bool, layout: ContentLayout) -> JobId {
        let added = self.rig.service.add_opened(AddRequest {
            category: Some("tv".into()),
            unpack: Some(false),
            placement: Placement {
                save_path: Some(text(self.dir.parent().unwrap())),
                seed_mode,
                layout: Some(layout),
                ..Placement::default()
            },
            ..request(AddSource::Metainfo(metainfo))
        });
        let job_id = added.await.unwrap();
        self.assert_rows(job_id).await;
        job_id
    }

    // The content held, listed under the same names by another torrent.
    pub(super) async fn twin(&self) -> JobId {
        let [a, b] = content();
        self.in_place(metainfo(
            "held",
            &[("a.bin", &a), ("sub/b.bin", &b)],
            PIECE,
            true,
        ))
        .await
    }

    // The table says where each file of `job_id` is.
    pub(super) async fn assert_rows(&self, job_id: JobId) {
        let db = self.rig.db.clone();
        let held = tokio::task::spawn_blocking(move || db.path_rows_hold(job_id));
        assert!(held.await.unwrap().unwrap(), "torrent {}", job_id.0);
    }

    // Every byte of `job_id` reads through its own storage as `whole`.
    pub(super) async fn assert_reads(&self, job_id: JobId, whole: &[u8]) {
        let (layout, intake) = {
            let live = self.rig.service.inner.live.lock().await;
            let torrent = &live[&job_id];
            (
                Arc::clone(torrent.layout.as_ref().unwrap()),
                torrent.intake.clone().unwrap(),
            )
        };
        let storage = PieceStorage::new(
            Arc::clone(&layout),
            intake as Arc<dyn Pieces>,
            self.rig.service.resident(job_id),
        );
        let whole = whole.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut start = 0;
            for (at, file) in layout.files().enumerate() {
                let end = start + file.length as usize;
                let mut bytes = vec![0; end - start];
                storage.pread_exact(at, 0, &mut bytes).unwrap();
                assert_eq!(bytes, whole[start..end], "file {at}");
                start = end;
            }
            assert_eq!(start, whole.len());
        })
        .await
        .unwrap();
    }

    pub(super) async fn remove(&self, job_id: JobId) {
        self.rig.service.remove(job_id, true).await.unwrap();
    }

    // The history entry of the torrent held is deleted with its files, or
    // why not.
    async fn delete_entry(&self) -> Option<SchedulerError> {
        self.delete_entry_of(self.source).await
    }

    pub(super) async fn delete_entry_of(&self, job_id: JobId) -> Option<SchedulerError> {
        let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
            &self.rig.db,
            &Location::local(self.rig.dir.path().join("work")),
            &[],
            std::collections::BTreeSet::from([job_id]),
            true,
            weaver_server_composition::DuplicateIdentityOnDelete::Forget,
        )
        .await;
        let refused = outcome.unwrap().refused.remove(&job_id);
        assert_eq!(deleted.contains(&job_id), refused.is_none());
        refused
    }
}

// The first of two torrents at one place goes with its files: every one
// stays and the other reads them. The other goes with its files: they go,
// and so does the folder made for the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_torrent_at_a_place_takes_the_files() {
    let held = Held::new().await;
    let twin = held.twin().await;
    held.assert_rows(held.source).await;

    held.remove(held.source).await;
    held.assert_held_whole();
    held.assert_reads(twin, &content().concat()).await;
    held.assert_rows(twin).await;

    held.remove(twin).await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    held.rig.service.stop().await;
}

// The other order: the torrent added over the files deletes none of them,
// and the one that made them still does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_torrent_added_in_place_goes_first() {
    let held = Held::new().await;
    let twin = held.twin().await;
    let before = tree(&held.dir);

    held.remove(twin).await;
    assert_eq!(tree(&held.dir), before);
    held.assert_reads(held.source, &content().concat()).await;

    held.remove(held.source).await;
    assert!(!held.dir.exists());
    held.rig.service.stop().await;
}

// Both removed in one call: neither keeps a file for the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn torrents_at_one_place_removed_together_leave_nothing() {
    let held = Held::new().await;
    let twin = held.twin().await;
    held.rig
        .service
        .remove_many(&[(held.source, true), (twin, true)], true)
        .await;
    assert!(held.rig.service.torrent(held.source).await.is_none());
    assert!(held.rig.service.torrent(twin).await.is_none());
    assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
    held.rig.service.stop().await;
}

// The other torrent lists one of the two files: only the one it does not
// list goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_files_the_other_torrent_lists_stay() {
    let held = Held::new().await;
    let [a, _] = content();
    let part = held
        .in_place(metainfo("held", &[("a.bin", &a)], PIECE, true))
        .await;
    held.remove(held.source).await;
    assert_eq!(files_under(&held.dir), [held.dir.join("a.bin")]);
    assert!(!held.dir.join("sub").exists());
    held.assert_reads(part, &a).await;
    held.remove(part).await;
    assert!(!held.dir.exists());
    held.rig.service.stop().await;
}

// The other torrent's files take the names of the first one's: it has none
// of its own on disk, so nothing moves and nothing is written over, and both
// have the files from then on. A name no torrent lists is taken as ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_renamed_onto_the_files_of_another_shares_them() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let other = held
        .laid(
            renamed(&a, &b, true, None),
            false,
            ContentLayout::NoSubfolder,
        )
        .await;
    std::fs::write(held.dir.join("theirs.bin"), b"theirs").unwrap();
    let taken = Some(RenameCode::NameTaken);
    assert_eq!(
        refusal(service.rename_file(other, 1, "held/theirs.bin").await),
        taken
    );
    held.assert_rows(other).await;
    std::fs::remove_file(held.dir.join("theirs.bin")).unwrap();
    let before = tree(&held.dir);

    service.rename_folder(other, "x", "held/sub").await.unwrap();
    held.assert_rows(other).await;
    for (file, name) in [(0, "held/sub/b.bin"), (1, "held/a.bin")] {
        service.rename_file(other, file, name).await.unwrap();
        held.assert_rows(other).await;
    }
    assert_eq!(tree(&held.dir), before);
    held.assert_held_whole();
    // Its own now, it is not renamed from under the first.
    assert_eq!(
        refusal(service.rename_file(other, 1, "held/c.bin").await),
        Some(RenameCode::SharedFile)
    );

    held.remove(held.source).await;
    held.assert_held_whole();
    held.assert_reads(other, &[b, a].concat()).await;
    held.remove(other).await;
    assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
    service.stop().await;
}

// It has the file on disk itself: the other's stays where it is, and so does
// its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_on_disk_takes_no_shared_name() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, _] = content();
    let other = held
        .laid(
            metainfo("one.bin", &[("one.bin", &a)], PIECE, true),
            false,
            ContentLayout::NoSubfolder,
        )
        .await;
    let own = held.dir.parent().unwrap().join("one.bin");
    std::fs::write(&own, &a).unwrap();
    assert_eq!(
        refusal(service.rename_file(other, 0, "held/a.bin").await),
        Some(RenameCode::NameTaken)
    );
    assert!(own.is_file());
    held.assert_held_whole();
    held.assert_rows(other).await;
    service.stop().await;
}

// The folder of the other torrent takes the name of the first one's, whose
// files have its names: it is that folder from then on, and nothing moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_root_folder_renamed_onto_that_of_another_is_shared() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let as_named = |name| {
        metainfo(
            name,
            &[("a.bin", a.as_slice()), ("sub/b.bin", b.as_slice())],
            PIECE,
            true,
        )
    };
    let other = held.placed(as_named("other"), false).await;
    let before = tree(&held.dir);
    service
        .rename_root_folder_as(CallerScope::Admin, other, "held")
        .await
        .unwrap();
    held.assert_rows(other).await;
    assert_eq!(tree(&held.dir), before);
    assert!(!held.dir.with_file_name("other").exists());
    held.assert_reads(other, &content().concat()).await;

    // Files no torrent lists are not taken up so: a folder beside them is
    // made, as for any name in use.
    let third = held.placed(as_named("third"), false).await;
    let loose = held.dir.with_file_name("loose");
    std::fs::create_dir(&loose).unwrap();
    std::fs::write(loose.join("a.bin"), &a).unwrap();
    service
        .rename_root_folder_as(CallerScope::Admin, third, "loose")
        .await
        .unwrap();
    let to = service.torrent(third).await.unwrap().storage_dir.unwrap();
    assert_ne!(Path::new(&to), loose);
    held.assert_rows(third).await;

    held.remove(held.source).await;
    held.assert_held_whole();
    held.assert_reads(other, &content().concat()).await;
    held.remove(other).await;
    assert!(!held.dir.join("a.bin").exists());
    assert!(loose.join("a.bin").is_file());
    service.stop().await;
}

// A removal stopped at a point of `hold`, and what lets it go on.
struct HeldRemoval {
    removing: tokio::task::JoinHandle<Result<(), ActionError>>,
    release: tokio::sync::oneshot::Sender<()>,
}

impl HeldRemoval {
    async fn of(held: &Held, hold: &crate::torrents::service::Hold) -> Self {
        let (reached, at_hold) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        hold.set(reached, released);
        let (service, source) = (held.rig.service.clone(), held.source);
        let removing = tokio::spawn(async move { service.remove(source, true).await });
        at_hold.await.unwrap();
        Self { removing, release }
    }

    async fn end(self) {
        self.release.send(()).unwrap();
        self.removing.await.unwrap().unwrap();
    }
}

// A torrent added over the files of one being removed. Its rows written
// before the removal's mark, the removal finds them and leaves the files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_add_before_the_mark_of_a_removal_keeps_the_files() {
    let held = Held::new().await;
    let removal = HeldRemoval::of(&held, &held.rig.service.inner.holds.mark).await;
    let twin = held.twin().await;
    removal.end().await;
    held.assert_held_whole();
    held.assert_reads(twin, &content().concat()).await;
    held.remove(twin).await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    held.rig.service.stop().await;
}

// The mark first: the add is refused, and nothing of it is kept. Once the
// files are gone it is taken, and lists none as there before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_add_after_the_mark_of_a_removal_is_refused_until_it_ends() {
    use crate::torrents::admission::Refusal;
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let again = || AddRequest {
        placement: Placement {
            save_path: Some(text(held.dir.parent().unwrap())),
            layout: Some(ContentLayout::Original),
            ..Placement::default()
        },
        ..request(AddSource::Metainfo(metainfo(
            "held",
            &[("a.bin", &a), ("sub/b.bin", &b)],
            PIECE,
            true,
        )))
    };
    let removal = HeldRemoval::of(&held, &service.inner.holds.marked).await;
    match service.add_opened(again()).await {
        Err(AddError::Refused(Refusal::FilesLeaving(other))) => assert_eq!(other, held.source),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        service.inner.live.lock().await.keys().collect::<Vec<_>>(),
        [&held.source]
    );
    held.assert_held_whole();
    removal.end().await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));

    let twin = service.add_opened(again()).await.unwrap();
    held.assert_rows(twin).await;
    fetch_every_piece(service, twin, &content().concat()).await;
    held.assert_held_whole();
    held.remove(twin).await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    service.stop().await;
}

// A magnet's metainfo that comes after the mark waits for the removal to
// end, and is placed then; one that comes before it keeps the files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_whose_files_are_leaving_waits_for_them_to_be_gone() {
    for marked_first in [true, false] {
        let held = Held::new().await;
        let service = &held.rig.service;
        let [a, b] = content();
        let bytes = metainfo("held", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, true);
        let (tracker, _heard) = hearing_tracker().await;
        let hash = parse(&bytes).unwrap().hashes.v1.unwrap().as_string();
        let magnet = service
            .add_opened(AddRequest {
                paused: true,
                placement: Placement {
                    save_path: Some(text(held.dir.parent().unwrap())),
                    layout: Some(ContentLayout::Original),
                    ..Placement::default()
                },
                ..request(AddSource::Magnet(format!(
                    "magnet:?xt=urn:btih:{hash}&tr={tracker}"
                )))
            })
            .await
            .unwrap();
        let holds = &service.inner.holds;
        let hold = match marked_first {
            true => &holds.marked,
            false => &holds.mark,
        };
        let removal = HeldRemoval::of(&held, hold).await;
        let (waiting, waits) = tokio::sync::oneshot::channel();
        let (go_on, released) = tokio::sync::oneshot::channel();
        holds.leaving.set(waiting, released);
        let resolving = tokio::spawn({
            let service = service.clone();
            async move {
                service
                    .resolved(magnet, Bytes::from(bytes), &[], Default::default())
                    .await
            }
        });
        if marked_first {
            waits.await.unwrap();
            held.assert_held_whole();
            let stored = held.rig.db.get_torrent(magnet).unwrap().unwrap();
            assert!(stored.metainfo.is_none());
            assert!(stored.storage_dir.is_none());
            go_on.send(()).unwrap();
            removal.end().await;
            resolving.await.unwrap().unwrap();
            assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
        } else {
            resolving.await.unwrap().unwrap();
            removal.end().await;
            held.assert_held_whole();
            held.assert_reads(magnet, &content().concat()).await;
        }
        held.assert_rows(magnet).await;
        held.remove(magnet).await;
        assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
        service.stop().await;
    }
}

// Hard links are files of their own: the paths differ, so neither keeps the
// other's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hard_links_are_not_shared_files() {
    let held = Held::new().await;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    held.assert_rows(added.job_id).await;
    held.remove(held.source).await;
    assert!(!held.dir.exists());
    assert_placed(&dir);
    held.remove(added.job_id).await;
    assert_eq!(files_under(&held.place()), Vec::<PathBuf>::new());
    held.rig.service.stop().await;
}

// A cross-seed's own files, whatever they were made as and whether it has
// them all, are kept for a torrent added where they are, and go with that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seeds_files_stay_for_a_torrent_added_over_them() {
    let clones = Mount {
        clones: true,
        hard_links: true,
    };
    for (links, partial) in [(clones, false), (HARD_LINKS, false), (HARD_LINKS, true)] {
        let held = Held::new().await;
        let service = &held.rig.service;
        let [a, b] = content();
        let (cross_seed, dir) = if partial {
            held.starts_with(0).await;
            let candidate = with_one_more("Other", &lacking(), true, None);
            let job_id = held.partly(candidate, links).await.unwrap().job_id;
            held.decided(job_id).await;
            let dir = service.torrent(job_id).await.unwrap().storage_dir;
            (job_id, PathBuf::from(dir.unwrap()))
        } else {
            let (added, dir) = held.seeded(links, false).await;
            (added.job_id, dir)
        };
        held.assert_rows(cross_seed).await;
        let over = service
            .add_opened(AddRequest {
                unpack: Some(false),
                placement: Placement {
                    save_path: Some(text(dir.parent().unwrap())),
                    seed_mode: true,
                    layout: Some(ContentLayout::Original),
                    ..Placement::default()
                },
                ..request(AddSource::Metainfo(metainfo(
                    "Other",
                    &[("one.bin", &a), ("x/two.bin", &b)],
                    PIECE,
                    true,
                )))
            })
            .await
            .unwrap();

        held.remove(cross_seed).await;
        assert_placed(&dir);
        assert!(!dir.join("y/new.bin").exists());
        held.assert_held_whole();
        held.assert_reads(over, &content().concat()).await;
        held.remove(over).await;
        assert_eq!(files_under(&held.place()), Vec::<PathBuf>::new());
        held.assert_held_whole();
        service.stop().await;
    }
}

// A path that differs in case alone is the same file only where the disk
// says so.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_path_of_another_case_is_shared_when_the_disk_says_so() {
    use std::os::unix::fs::MetadataExt;
    let held = Held::new().await;
    let id = |name: &str| {
        let found = std::fs::metadata(held.dir.join(name)).ok()?;
        Some((found.dev(), found.ino()))
    };
    let one_file = id("a.bin") == id("A.BIN");
    let [a, _] = content();
    let other = held
        .placed(metainfo("held", &[("A.BIN", &a)], PIECE, true), false)
        .await;
    held.remove(held.source).await;
    assert_eq!(held.dir.join("a.bin").exists(), one_file);
    assert!(!held.dir.join("sub/b.bin").exists());
    held.remove(other).await;
    held.rig.service.stop().await;
}

// A torrent moves away from a place it shares: the files the other lists
// are copied and stay, and each torrent has its own from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_copies_the_files_another_torrent_lists() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let part = held
        .in_place(metainfo("held", &[("a.bin", &a)], PIECE, true))
        .await;
    let away = held.rig.dir.path().join("away");
    service
        .set_location(held.source, text(&away))
        .await
        .unwrap();
    let to = PathBuf::from(
        service
            .torrent(held.source)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    assert_eq!(to, away.join("held"));
    // The shared file was copied, the other moved.
    assert_eq!(files_under(&held.dir), [held.dir.join("a.bin")]);
    assert_eq!(std::fs::read(to.join("a.bin")).unwrap(), a);
    assert_eq!(std::fs::read(to.join("sub/b.bin")).unwrap(), b);
    held.assert_rows(held.source).await;
    held.assert_reads(held.source, &content().concat()).await;
    held.assert_reads(part, &a).await;

    // Each one's removal takes its own.
    held.remove(held.source).await;
    assert!(!to.exists(), "{:?}", tree(&to));
    held.assert_reads(part, &a).await;
    held.remove(part).await;
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
    service.stop().await;
}

// The torrent added in place moves away: it takes copies, which are its own
// to delete, and the first one keeps every file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_in_place_moves_away_with_copies() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let twin = held.twin().await;
    let away = held.rig.dir.path().join("away");
    service.set_location(twin, text(&away)).await.unwrap();
    held.assert_held_whole();
    held.assert_rows(twin).await;
    held.assert_reads(twin, &content().concat()).await;
    held.assert_reads(held.source, &content().concat()).await;

    held.remove(twin).await;
    assert_eq!(files_under(&away), Vec::<PathBuf>::new());
    held.assert_held_whole();
    held.remove(held.source).await;
    assert!(!held.dir.exists());
    service.stop().await;
}

// A move to where another torrent's files are replaces and moves none of
// them, and each still goes only with the last that lists it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_onto_a_shared_place_and_away_again_keeps_the_files() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let twin = held.twin().await;
    let away = held.rig.dir.path().join("away");
    let back = text(held.dir.parent().unwrap());
    service.set_location(twin, text(&away)).await.unwrap();
    service.set_location(twin, back).await.unwrap();
    held.assert_rows(twin).await;
    held.assert_held_whole();
    held.remove(twin).await;
    held.assert_held_whole();
    held.assert_reads(held.source, &content().concat()).await;
    service.stop().await;
}

// A shared file on disk keeps its name, whichever torrent asks and by
// whichever rename; one not on disk only takes its new name in the torrent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shared_file_on_disk_is_not_renamed() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let twin = held.twin().await;
    let before = tree(&held.dir);
    let shared = Some(RenameCode::SharedFile);
    let source = held.source;
    assert_eq!(
        refusal(service.rename_file(source, 0, "c.bin").await),
        shared
    );
    assert_eq!(
        refusal(service.rename_folder(source, "sub", "bus").await),
        shared
    );
    assert_eq!(
        refusal(
            service
                .rename_root_folder_as(CallerScope::Admin, source, "other")
                .await
        ),
        shared
    );
    assert_eq!(
        refusal(service.rename_file(twin, 0, "held/c.bin").await),
        shared
    );
    assert_eq!(tree(&held.dir), before);
    held.assert_reads(twin, &content().concat()).await;

    std::fs::remove_file(held.dir.join("sub/b.bin")).unwrap();
    service.rename_file(source, 1, "sub/d.bin").await.unwrap();
    held.assert_rows(source).await;
    assert!(!held.dir.join("sub/d.bin").exists());
    service.stop().await;
}

// The paths of the other torrent are not indexed yet: every file stays, on
// disk and on the list of what the removed one had.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_not_indexed_yet_keeps_every_file() {
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    let held = Held::new().await;
    let twin = held.twin().await;
    forget_paths(&held.rig.db, twin).await;
    let away = held.rig.dir.path().join("away");
    held.rig
        .service
        .set_location(held.source, text(&away))
        .await
        .unwrap();
    held.assert_held_whole();
    let to = away.join("held");
    let files = files_under(&to);
    assert_eq!(files.len(), 2);

    held.remove(held.source).await;
    assert_eq!(files_under(&to), files);
    let kept = held.rig.db.job_history_files(&[held.source]).unwrap();
    let mut kept: Vec<PathBuf> = kept
        .into_values()
        .flatten()
        .map(|file| file.path.into())
        .collect();
    let mut files = files;
    kept.sort();
    files.sort();
    assert_eq!(kept, files);
    held.assert_held_whole();

    // Nor does a delete of its entry drop the list: the entry stays too,
    // until what the other torrent has is known.
    let refused = held.delete_entry().await;
    assert!(matches!(
        refused,
        Some(SchedulerError::FilesUnsettled(FilesUnsettled::Indexing))
    ));
    assert_eq!(files_under(&to).len(), 2);
    assert_eq!(
        held.rig.db.job_history_files(&[held.source]).unwrap()[&held.source].len(),
        2
    );
    crate::operations::recovery::index_torrent_paths(held.rig.db.clone()).await;
    assert!(held.delete_entry().await.is_none());
    assert_eq!(files_under(&to), Vec::<PathBuf>::new());
    held.assert_held_whole();
    held.rig.service.stop().await;
}

pub(super) async fn forget_paths(db: &Database, job_id: JobId) {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let datastore = db.datastore();
    SqlRuntime::execute(
        datastore.write_exec(),
        "DELETE FROM torrent_file_paths WHERE job_id = {}",
        &[SqlArg::I64(job_id.0 as i64)],
    )
    .await
    .unwrap();
}

// An archive of a usenet job's entry takes the job's folder whole, but not
// while a torrent has files in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_leaves_a_folder_a_torrent_has_files_in() {
    let held = Held::new().await;
    let [a, _] = content();
    let nzb = JobId(9_000);
    let dir = held.rig.dir.path().join("jobs/set");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("a.bin"), &a).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), nzb).unwrap();
    held.rig
        .db
        .insert_job_history(&history_row(nzb, &dir, crate::jobs::Protocol::Nzb))
        .unwrap();
    let added = held.rig.service.add_opened(AddRequest {
        placement: Placement {
            save_path: Some(text(dir.parent().unwrap())),
            seed_mode: true,
            ..Placement::default()
        },
        ..request(AddSource::Metainfo(metainfo(
            "set",
            &[("a.bin", &a)],
            PIECE,
            true,
        )))
    });
    let job_id = added.await.unwrap();
    let archived = archive(&held.rig, nzb).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::NotManaged,
        "{:?}",
        archived.message
    );
    held.assert_reads(job_id, &a).await;
    held.rig.service.stop().await;
}

// A torrent that shares nothing goes as it did: its files, the folders they
// leave empty and its own folder, and nothing it does not list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_that_shares_nothing_takes_its_own_files_alone() {
    let held = Held::new().await;
    let [a, _] = content();
    let apart = held
        .in_place(metainfo("apart", &[("a.bin", &a)], PIECE, true))
        .await;
    std::fs::write(held.dir.join("sub/theirs.txt"), b"theirs").unwrap();
    held.remove(held.source).await;
    assert_eq!(files_under(&held.dir), [held.dir.join("sub/theirs.txt")]);
    held.remove(apart).await;
    held.rig.service.stop().await;
}

// The rows follow the files through every change of where they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_path_rows_follow_the_files() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let source = held.source;
    held.assert_rows(source).await;
    service.rename_file(source, 0, "in/c.bin").await.unwrap();
    held.assert_rows(source).await;
    service.rename_folder(source, "sub", "bus").await.unwrap();
    held.assert_rows(source).await;
    service
        .rename_root_folder_as(CallerScope::Admin, source, "Renamed")
        .await
        .unwrap();
    held.assert_rows(source).await;
    service.rename_torrent(source, "shown").await.unwrap();
    held.assert_rows(source).await;
    let away = held.rig.dir.path().join("away");
    service.set_location(source, text(&away)).await.unwrap();
    held.assert_rows(source).await;
    service.set_category(source, None).await.unwrap();
    held.assert_rows(source).await;
    held.assert_reads(source, &content().concat()).await;

    let [a, b] = content();
    let layouts = [
        ContentLayout::Original,
        ContentLayout::Subfolder,
        ContentLayout::NoSubfolder,
    ];
    for (at, layout) in layouts.into_iter().enumerate() {
        let name = format!("laid{at}");
        let files: &[(&str, &[u8])] = match at {
            1 => &[("laid1", &a)],
            _ => &[("a.bin", &a), ("x/b.bin", &b)],
        };
        for save in [None, Some(text(&away.join(&name)))] {
            let private = save.is_some();
            let job_id = service
                .add_opened(AddRequest {
                    placement: Placement {
                        save_path: save,
                        layout: Some(layout),
                        ..Placement::default()
                    },
                    ..request(AddSource::Metainfo(metainfo(&name, files, PIECE, private)))
                })
                .await
                .unwrap();
            held.assert_rows(job_id).await;
        }
    }
    service.stop().await;
}

// A torrent that downloads in one folder and moves to another once whole
// has its rows in each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_path_rows_follow_a_finished_torrent_to_its_folder() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (save, download) = (
        held.rig.dir.path().join("save"),
        held.rig.dir.path().join("download"),
    );
    let job_id = service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(text(&save)),
                download_path: Some(text(&download)),
                ..Placement::default()
            },
            ..request(AddSource::Metainfo(plain("late", 3)))
        })
        .await
        .unwrap();
    held.assert_rows(job_id).await;
    let mut published = service.inner.published.subscribe();
    fetch_pieces(service, job_id, &[3; 3000], None, |_| {}).await;
    published
        .wait_for(|_| {
            let stored = held.rig.db.get_torrent(job_id).unwrap().unwrap();
            let at = stored.files_dir.or(stored.storage_dir).unwrap();
            Path::new(&at).starts_with(&save)
        })
        .await
        .unwrap();
    service.stop().await;
    held.assert_rows(job_id).await;
    assert_eq!(files_under(&download), Vec::<PathBuf>::new());
}

// A torrent added to be seeded as it is, with a file of it missing or short,
// is not taken as had: nothing is made in its place, and it is checked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seed_add_whose_files_are_not_there_has_nothing() {
    let held = Held::new().await;
    let [a, b] = content();
    let made = metainfo("other", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, true);
    let other = held.placed(made, true).await;
    {
        let live = held.rig.service.inner.live.lock().await;
        assert!(!live[&other].record.seed_mode);
        assert!(!live[&other].complete());
    }
    assert!(!held.dir.with_file_name("other").join("a.bin").exists());

    let short = held.dir.with_file_name("short");
    std::fs::create_dir(&short).unwrap();
    std::fs::write(short.join("a.bin"), &a[..a.len() - 1]).unwrap();
    let made = metainfo("short", &[("a.bin", &a)], PIECE, true);
    let other = held.placed(made, true).await;
    {
        let live = held.rig.service.inner.live.lock().await;
        assert!(!live[&other].record.seed_mode);
    }
    assert_eq!(
        std::fs::read(short.join("a.bin")).unwrap(),
        a[..a.len() - 1]
    );
    held.rig.service.stop().await;
}

impl Held {
    // Each of `going` is removed, with its files or not, by a start that
    // finds it marked.
    async fn finish_at_start(&self, going: &[(JobId, bool)]) {
        use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
        self.rig.service.stop().await;
        let (db, work) = (self.rig.db.clone(), self.rig.dir.path().join("work"));
        let going = going.to_vec();
        tokio::task::spawn_blocking(move || {
            db.mark_torrents_retiring(&going).unwrap();
            let finished = finish_retiring(&db, &Location::local(&work)).unwrap();
            assert_eq!(finished.len(), going.len());
            let archived = db.archive_retiring_torrents(finished);
            assert_eq!(archived.written.len(), going.len());
        })
        .await
        .unwrap();
    }
}

// How a torrent and its files go.
#[derive(Debug, Clone, Copy)]
enum Goes {
    Removed,
    Entry,
    Archived,
    Start,
}

// A torrent removed with its files kept leaves a history entry that lists
// them, and that keeps none: one added over them and gone with its files,
// whichever way, takes them. The first one's entry stays, listing what it
// listed, and its own delete then takes the folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_only_history_lists_go_with_a_torrent_over_them() {
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    for goes in [Goes::Removed, Goes::Entry, Goes::Archived, Goes::Start] {
        let held = Held::new().await;
        let service = &held.rig.service;
        let twin = held.twin().await;
        service.remove(held.source, false).await.unwrap();
        held.assert_held_whole();
        match goes {
            Goes::Removed => held.remove(twin).await,
            Goes::Entry => {
                service.remove(twin, false).await.unwrap();
                assert!(held.delete_entry_of(twin).await.is_none());
            }
            Goes::Archived => {
                service.remove(twin, false).await.unwrap();
                assert_eq!(
                    archive(&held.rig, twin).await.outcome,
                    crate::ArchiveHistoryOutcome::Archived
                );
            }
            Goes::Start => held.finish_at_start(&[(twin, true)]).await,
        }
        assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new(), "{goes:?}");
        let listed = held.rig.db.job_history_files(&[held.source]).unwrap();
        assert_eq!(listed[&held.source].len(), 2, "{goes:?}");
        assert!(held.delete_entry().await.is_none());
        assert!(!held.dir.exists(), "{goes:?}: {:?}", tree(&held.dir));
        service.stop().await;
    }
}

// Two torrents removed by one start, one of them keeping its files: it lists
// them still as the other goes, and they stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_a_torrent_leaving_keeps_stay_as_another_goes_beside_it() {
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    let held = Held::new().await;
    let twin = held.twin().await;
    held.finish_at_start(&[(held.source, false), (twin, true)])
        .await;
    held.assert_held_whole();
    let listed = held.rig.db.job_history_files(&[held.source]).unwrap();
    assert_eq!(listed[&held.source].len(), 2);
    assert!(held.delete_entry().await.is_none());
    assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
}

// One request removes more torrents than go to history at once, one of two at
// a place leaving its files and the other taking them, at either end of it:
// whichever is in the first chunk, and whichever made the folder, the files
// stay, listed by the entry of the one that left them, whose own delete then
// takes them and the folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_a_request_keeps_stay_whichever_chunk_their_torrents_are_in() {
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    use crate::torrents::service::HISTORY_CHUNK;
    for (made_it_keeps, keeper_first) in
        [(true, true), (true, false), (false, true), (false, false)]
    {
        let case = format!("made it keeps: {made_it_keeps}, keeper first: {keeper_first}");
        let held = Held::new().await;
        let service = &held.rig.service;
        let twin = held.twin().await;
        let (keeper, taker) = match made_it_keeps {
            true => (held.source, twin),
            false => (twin, held.source),
        };
        // As many between the two as fill the first chunk with either.
        let mut removals = Vec::with_capacity(HISTORY_CHUNK + 1);
        for n in 1..HISTORY_CHUNK {
            let other = plain(&format!("t{n}"), n as u8);
            let other = service
                .add_opened(request(AddSource::Metainfo(other)))
                .await
                .unwrap();
            removals.push((other, false));
        }
        let (first, last) = match keeper_first {
            true => ((keeper, false), (taker, true)),
            false => ((taker, true), (keeper, false)),
        };
        removals.insert(0, first);
        removals.push(last);
        assert_eq!(removals.chunks(HISTORY_CHUNK).count(), 2);

        let outcome = service.remove_many(&removals, true).await;
        assert_eq!(outcome.len(), removals.len(), "{case}");
        assert!(outcome.values().all(Result::is_ok), "{case}: {outcome:?}");
        held.assert_held_whole();
        let listed = held.rig.db.job_history_files(&[keeper]).unwrap();
        assert_eq!(listed[&keeper].len(), 2, "{case}");
        assert!(held.delete_entry_of(keeper).await.is_none(), "{case}");
        assert!(!held.dir.exists(), "{case}: {:?}", tree(&held.dir));
        service.stop().await;
    }
}

// A finished usenet job's entry lists a file, and a torrent added over it is
// removed with its files: the file goes, and the entry stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_a_usenet_entry_lists_goes_with_a_torrent_over_it() {
    use crate::history::queries::HistoryQueries;
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    let held = Held::new().await;
    let [a, _] = content();
    let nzb = JobId(9_000);
    let dir = held.rig.dir.path().join("jobs/set");
    let file = dir.join("a.bin");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(&file, &a).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), nzb).unwrap();
    let db = &held.rig.db;
    db.insert_job_history(&history_row(nzb, &dir, crate::jobs::Protocol::Nzb))
        .unwrap();
    SqlRuntime::execute(
        db.datastore().write_exec(),
        "INSERT INTO job_history_files (job_id, path, whole) VALUES ({}, {}, {})",
        &[
            SqlArg::I64(nzb.0 as i64),
            SqlArg::Text(text(&file)),
            SqlArg::Bool(false),
        ],
    )
    .await
    .unwrap();
    let added = held.rig.service.add_opened(AddRequest {
        placement: Placement {
            save_path: Some(text(dir.parent().unwrap())),
            seed_mode: true,
            ..Placement::default()
        },
        ..request(AddSource::Metainfo(metainfo(
            "set",
            &[("a.bin", &a)],
            PIECE,
            true,
        )))
    });
    let job_id = added.await.unwrap();
    held.assert_reads(job_id, &a).await;

    held.remove(job_id).await;
    assert!(!file.exists());
    assert_eq!(db.job_history_files(&[nzb]).unwrap()[&nzb].len(), 1);
    assert!(db.get_job_history(nzb.0).unwrap().is_some());
    held.rig.service.stop().await;
}

// Two entries that list the same files: neither keeps them from the other.
// The first deleted or archived takes them, and the other goes after it as
// one whose files are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_takes_the_files_another_entry_lists() {
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    for together in [false, true] {
        for archived in [false, true] {
            let held = Held::new().await;
            let twin = held.twin().await;
            for job_id in [held.source, twin] {
                held.rig.service.remove(job_id, false).await.unwrap();
            }
            held.assert_held_whole();
            let turns: Vec<Vec<JobId>> = match together {
                true => vec![vec![held.source, twin]],
                false => vec![vec![held.source], vec![twin]],
            };
            for ids in turns {
                let db = &held.rig.db;
                let work = Location::local(held.rig.dir.path().join("work"));
                let last = ids.contains(&twin);
                let ids = ids.into_iter().collect();
                if archived {
                    let archived =
                        crate::history::delete_files::archive_history(db, &work, &[], ids, 5, 50)
                            .await
                            .unwrap();
                    for (job_id, one) in archived {
                        let outcome = match job_id == twin {
                            true => crate::ArchiveHistoryOutcome::AlreadyGone,
                            false => crate::ArchiveHistoryOutcome::Archived,
                        };
                        assert_eq!(one.outcome, outcome, "{:?}", one.message);
                    }
                } else {
                    let forget = weaver_server_composition::DuplicateIdentityOnDelete::Forget;
                    let (_, outcome) = crate::history::delete_files::delete_history_rows(
                        db,
                        &work,
                        &[],
                        ids,
                        true,
                        forget,
                    )
                    .await;
                    assert!(outcome.unwrap().refused.is_empty());
                }
                assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
                if !last {
                    assert_eq!(db.job_history_files(&[twin]).unwrap()[&twin].len(), 2);
                }
            }
            assert!(!held.dir.exists(), "{:?}", tree(&held.dir));
            held.rig.service.stop().await;
        }
    }
}

// Another torrent lists a file in the same folder: whichever way the first
// one goes, its own file there goes and the other's stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_beside_one_another_torrent_lists_goes_every_way() {
    for goes in [Goes::Removed, Goes::Entry, Goes::Start] {
        let held = Held::new().await;
        let [a, _] = content();
        let theirs = held.dir.join("sub/c.bin");
        std::fs::write(&theirs, &a).unwrap();
        let beside = metainfo("held", &[("sub/c.bin", &a)], PIECE, true);
        held.in_place(beside).await;
        match goes {
            Goes::Entry => {
                held.rig.service.remove(held.source, false).await.unwrap();
                assert!(held.delete_entry().await.is_none());
            }
            Goes::Start => held.finish_at_start(&[(held.source, true)]).await,
            _ => held.remove(held.source).await,
        }
        assert_eq!(files_under(&held.dir), [theirs], "{goes:?}");
        held.rig.service.stop().await;
    }
}

// A start that cannot say which files another torrent lists leaves them all
// and lists them as the removed one's, as a live removal does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_lists_the_files_it_spares() {
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    let held = Held::new().await;
    let twin = held.twin().await;
    forget_paths(&held.rig.db, twin).await;
    held.finish_at_start(&[(held.source, true)]).await;
    held.assert_held_whole();
    let listed = held.rig.db.job_history_files(&[held.source]).unwrap();
    assert_eq!(listed[&held.source].len(), 2);
}
