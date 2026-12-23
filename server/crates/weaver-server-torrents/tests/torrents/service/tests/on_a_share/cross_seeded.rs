// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Torrents that list the same files, on a share and on this machine: one
// cross-seeded over the files where they are, one of other content that
// comes to them, and which files go with each.

use std::io;

use weaver_server_cross_seed::matcher::Mode;
use weaver_server_disk::runtime::fs::Linked;
use weaver_server_disk::store::DiskFile;
use weaver_server_torrent_store::torrents::cross_place::{Links, OnMount};
use weaver_server_torrent_store::torrents::model::LinkKind;
use weaver_server_torrents::torrents::service::cross_seed::CrossSeedStart;
use weaver_server_torrents::torrents::status::Stated;
use weaver_server_torrents::torrents::store::LinkedFault;

use super::*;

type Files = BTreeMap<String, Vec<u8>>;

// A disk of this machine that makes no link.
struct NoLinks;

impl Links for NoLinks {
    fn clone_file(&self, _source: &DiskFile, _to: &Location) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }

    fn hard_link(&self, _source: &Location, _to: &Location) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }
}

impl Place {
    // The links made there: a share's own, and none on this machine, where
    // the files would be linked otherwise.
    fn links(&self) -> Arc<dyn Links> {
        match self {
            Self::Share(_) => Arc::new(OnMount),
            Self::Here(_) => Arc::new(NoLinks),
        }
    }
}

// The files `two_files` has, under other names in the other order.
fn renamed() -> (Vec<u8>, Vec<u8>) {
    let (a, b) = two_files();
    let bytes = metainfo("other", &[("x/two.bin", &b), ("one.bin", &a)], PIECE, true);
    (bytes, [b, a].concat())
}

// The torrent that has the files, and another cross-seeded over them where
// they are, with what is there as the first left it.
async fn seeded_over(place: &Place, rig: &Rig) -> (JobId, JobId, Files) {
    let (source, _) = completed(rig, "show").await;
    let before = place.files();
    let (bytes, whole) = renamed();
    let added = rig
        .service
        .cross_seed_by(bytes, Mode::default(), place.links())
        .await
        .unwrap();
    assert_eq!(added.source, source);
    assert_eq!(added.link, LinkKind::InPlace);
    assert_eq!(added.start, CrossSeedStart::Seeds);
    seeds_from(&rig.service, added.job_id, &whole).await;
    assert_eq!(place.files(), before);
    assert!(!place.found().contains_key("complete/tv/cross-seed"));
    (source, added.job_id, before)
}

async fn seeds_from(service: &TorrentService, job_id: JobId, whole: &[u8]) {
    view_once(service, job_id, |view| view.state == TorrentState::Seeding).await;
    assert_eq!(upload_read(service, job_id).await.unwrap(), whole[..PIECE]);
}

// A cross-seed seeds from its source's files with nothing placed, after a
// restart too, and is stored where they are.
async fn a_cross_seed_is_added_over_the_files(place: Place) {
    let rig = rig_in(&place).await;
    let (_, job_id, before) = seeded_over(&place, &rig).await;
    let end = place.at("complete").join("tv").join("show").to_string();
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.storage_dir.as_deref(), Some(end.as_str()));
    assert_eq!(stored.cross_seed.unwrap().link, Some(LinkKind::InPlace));
    rig.service.stop().await;

    let again = service_in(&place, &rig.db, rig.dir.path(), &rig.routes, job_env()).await;
    again.tick().await;
    again.restored().await;
    let (_, whole) = renamed();
    seeds_from(&again, job_id, &whole).await;
    again.stop().await;
    assert_eq!(place.files(), before);
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_is_added_over_files_on_a_share() {
    a_cross_seed_is_added_over_the_files(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_is_added_over_files_on_this_machine() {
    a_cross_seed_is_added_over_the_files(Place::here()).await;
}

// A torrent of other content under the names another has there stops, typed,
// before it writes: a piece handed to it is refused and the files stay.
async fn a_torrent_stops_before_anothers_files(place: Place) {
    let rig = rig_in(&place).await;
    let (source, whole) = completed(&rig, "show").await;
    let before = place.files();
    let (a, b) = (data(3 * PIECE as u32 + 500, 3), data(2 * PIECE as u32, 5));
    let rival = metainfo("show", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, true);
    let job_id = rig
        .service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(place.at("complete").join("tv").to_string()),
                layout: Some(ContentLayout::Original),
                ..Placement::default()
            },
            ..in_tv(AddSource::Metainfo(rival))
        })
        .await
        .unwrap();
    let due = LinkedFault::ListedByAnother { other: source };
    view_once(&rig.service, job_id, |view| {
        view.state == TorrentState::Stopped
            && matches!(view.stated, Some(Stated::Linked(seen)) if seen == due)
    })
    .await;

    let store = rig.service.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();
    let refused = tokio::task::spawn_blocking(move || {
        store.verified(0, &Bytes::copy_from_slice(&a[..PIECE]))
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(LinkedFault::of(&refused), Some(due));

    assert_eq!(place.files(), before);
    seeds_from(&rig.service, source, &whole).await;
    rig.service.stop().await;
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_stops_before_anothers_files_on_a_share() {
    a_torrent_stops_before_anothers_files(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_stops_before_anothers_files_on_this_machine() {
    a_torrent_stops_before_anothers_files(Place::here()).await;
}

// Either of the two removed with its files leaves those the other lists,
// and the other goes on seeding them. The last one takes them, and the
// folder.
async fn shared_files_go_with_the_last_torrent(place: Place, source_first: bool) {
    let rig = rig_in(&place).await;
    let (source, over, before) = seeded_over(&place, &rig).await;
    let (of_source, of_over) = (metainfo_of("show").1, renamed().1);
    let (first, last, whole) = match source_first {
        true => (source, over, of_over),
        false => (over, source, of_source),
    };
    rig.service.remove(first, true).await.unwrap();
    assert!(rig.db.get_torrent(first).unwrap().is_none());
    assert_eq!(place.files(), before);
    seeds_from(&rig.service, last, &whole).await;

    rig.service.remove(last, true).await.unwrap();
    assert!(place.files().is_empty(), "{:?}", place.found().keys());
    assert!(!place.found().contains_key("complete/tv/show"));
    rig.service.stop().await;
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_a_source_shares_on_a_share_go_with_the_last_torrent() {
    shared_files_go_with_the_last_torrent(Place::share(), true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_a_source_shares_on_this_machine_go_with_the_last_torrent() {
    shared_files_go_with_the_last_torrent(Place::here(), true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_a_cross_seed_shares_on_a_share_go_with_the_last_torrent() {
    shared_files_go_with_the_last_torrent(Place::share(), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_a_cross_seed_shares_on_this_machine_go_with_the_last_torrent() {
    shared_files_go_with_the_last_torrent(Place::here(), false).await;
}
