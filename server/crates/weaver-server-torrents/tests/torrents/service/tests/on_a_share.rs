// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Torrents whose folders are on a share, and the same on this machine.

use std::collections::BTreeMap;

use weaver_server_disk::operations::disk::{
    DiskProbeError, DiskSpace, StorageCapacity, StorageRoot,
};
use weaver_server_disk::operations::room_wait::Disk as RoomDisk;
use weaver_server_disk::store::test_shares::TestShare;
use weaver_server_disk::store::{Disk, Location};

use super::*;
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::rename::RenameCode;
use weaver_server_auth::auth::CallerScope;

mod cross_seeded;

const ROOM: u64 = 64 * 1024 * 1024;
const PIECE: usize = 16_384;

type Found = BTreeMap<String, Option<Vec<u8>>>;
type Ended = tokio::sync::broadcast::Receiver<FinishedTorrent>;

// Where a torrent's folders are.
enum Place {
    Share(TestShare),
    Here(tempfile::TempDir),
}

impl Place {
    fn share() -> Self {
        Self::Share(TestShare::installed(ROOM))
    }

    fn here() -> Self {
        Self::Here(tempfile::tempdir().unwrap())
    }

    fn at(&self, name: &str) -> Location {
        match self {
            Self::Share(share) => share.root().join(name),
            Self::Here(dir) => Location::local(dir.path().join(name)),
        }
    }

    // What is there: a file's bytes, or nothing for a folder.
    fn found(&self) -> Found {
        match self {
            Self::Share(share) => share.everything(),
            Self::Here(dir) => everything(dir.path()),
        }
    }

    // The files there but the markers of Weaver's folders.
    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        self.found()
            .into_iter()
            .filter(|(at, _)| !at.ends_with(".weaver-output-dir"))
            .filter_map(|(at, bytes)| Some((at, bytes?)))
            .collect()
    }

    fn put(&self, name: &str, bytes: &[u8]) {
        let disk = Disk::local();
        let at = self.at(name);
        disk.create_dir_all_blocking(&at.parent().unwrap()).unwrap();
        disk.write_blocking(&at, bytes).unwrap();
    }

    fn replace_with_link(&self, name: &str, to: &str) {
        let Self::Share(share) = self else {
            panic!("only a share here is given a link");
        };
        let (disk, at) = (Disk::local(), self.at(name));
        match disk.stat_entry_blocking(&at).unwrap().is_folder() {
            true => disk.remove_dir_all_blocking(&at).unwrap(),
            false => disk.remove_file_blocking(&at).unwrap(),
        }
        assert!(share.add_link(name, to));
    }
}

fn everything(dir: &Path) -> Found {
    let mut found = Found::new();
    let mut folders = vec![dir.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(dir).unwrap().to_str().unwrap();
            let bytes = path.is_file().then(|| std::fs::read(&path).unwrap());
            found.insert(name.replace('\\', "/"), bytes);
            if path.is_dir() {
                folders.push(path);
            }
        }
    }
    found
}

fn owned(files: &[(&str, &[u8])]) -> BTreeMap<String, Vec<u8>> {
    files
        .iter()
        .map(|(at, bytes)| ((*at).to_owned(), bytes.to_vec()))
        .collect()
}

// Bytes that repeat nowhere within a piece.
fn data(len: u32, seed: u32) -> Vec<u8> {
    (0..len)
        .map(|at| (at.wrapping_mul(2_654_435_761).wrapping_add(seed) >> 13) as u8)
        .collect()
}

// A torrent's data is nowhere under the service's own folder, and no local
// folder was made of a share's text.
fn nothing_was_written_here(rig: &Rig, whole: &[u8]) {
    for (at, bytes) in everything(rig.dir.path()) {
        let Some(bytes) = bytes else { continue };
        assert!(
            !whole
                .as_chunks::<64>()
                .0
                .iter()
                .any(|part| bytes.windows(64).any(|held| held == part)),
            "{at} holds the torrent's data"
        );
        assert!(!at.ends_with(".bin"), "{at}");
    }
    assert!(!Path::new("/smb").exists());
}

// A service over `db` and `dir` whose working root, completed root and
// incomplete folder are in `place`.
async fn service_in(
    place: &Place,
    db: &Database,
    dir: &Path,
    routes: &Arc<FakeRoutes>,
    env: JobEnv,
) -> TorrentService {
    let env = JobEnv {
        work: place.at("work"),
        ..env
    };
    let routes = Arc::clone(routes) as Arc<dyn Routes>;
    let service = service_working_in(db, dir, routes, env, set_clock());
    let text = |name: &str| PathBuf::from(place.at(name).to_string());
    let mut settings = service.settings();
    settings.complete_dir = text("complete");
    settings.torrent.incomplete_dir = Some(text("incomplete"));
    service.set_settings(settings).await;
    service.publish_to(queue());
    service.open().await.unwrap();
    service
}

async fn rig_on(place: &Place, env: JobEnv) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let routes = Arc::new(FakeRoutes::default());
    on_loopback(&routes);
    let service = service_in(place, &db, dir.path(), &routes, env).await;
    Rig {
        service,
        routes,
        db,
        dir,
    }
}

async fn rig_in(place: &Place) -> Rig {
    rig_on(place, job_env()).await
}

// The disks of `place`, and of the service's own folder, read once.
fn capacity_of(place: &Place) -> Arc<StorageCapacity> {
    let roots = ["work", "complete", "work"].map(|name| place.at(name));
    let capacity = Arc::new(StorageCapacity::with_probe(
        roots,
        super::disk_room::NEVER,
        Arc::new(|at: &Location| {
            let space = Disk::local()
                .space_blocking(at)
                .map_err(|error| DiskProbeError::Io(error.into()))?;
            Ok(DiskSpace {
                total_bytes: space.total,
                available_bytes: space.free,
            })
        }),
    ));
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    capacity
}

// The two files every torrent here has, under a folder of its own.
fn two_files() -> (Vec<u8>, Vec<u8>) {
    (data(3 * PIECE as u32 + 500, 1), data(2 * PIECE as u32, 7))
}

fn metainfo_of(name: &str) -> (Vec<u8>, Vec<u8>) {
    let (a, b) = two_files();
    let bytes = metainfo(name, &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, true);
    (bytes, [a, b].concat())
}

fn in_tv(source: AddSource) -> AddRequest {
    AddRequest {
        category: Some("tv".into()),
        ..request(source)
    }
}

// Once the torrent's download has ended, as `ended` hears it, and it seeds.
// Its end is raised after its files have moved to where they stay and the
// folder it downloaded in is gone. Its row lets go of the move before the
// move begins, so the row does not tell that. `ended` listens from before
// the last piece is had.
async fn settled(rig: &Rig, mut ended: Ended, job_id: JobId) -> TorrentView {
    while ended.recv().await.unwrap().job_id != job_id {}
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert!(stored.completed_at_ms.is_some());
    assert_eq!(stored.move_to, None);
    view_once(&rig.service, job_id, |view| {
        view.state == TorrentState::Seeding
    })
    .await
}

// A torrent of category `tv` fetched whole and moved to where it stays.
async fn completed(rig: &Rig, name: &str) -> (JobId, Vec<u8>) {
    let (bytes, whole) = metainfo_of(name);
    let job_id = rig
        .service
        .add_opened(in_tv(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    let ended = rig.service.subscribe_finished();
    fetch_every_piece(&rig.service, job_id, &whole).await;
    settled(rig, ended, job_id).await;
    (job_id, whole)
}

async fn a_torrent_file_completes_out_of_the_incomplete_folder(place: Place) {
    let capacity = capacity_of(&place);
    let rig = rig_on(&place, super::disk_room::disk_env(&capacity)).await;
    let (bytes, whole) = metainfo_of("show");
    let job_id = rig
        .service
        .add_opened(in_tv(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    // Its pieces are booked on the disk both folders are on, the completed
    // root's.
    let on = super::disk_room::placed(&rig.service, job_id).await;
    assert_eq!(on.disk, RoomDisk::Root(StorageRoot::Complete));
    // It runs once its start was judged there.
    handle_of(&rig.service, job_id)
        .await
        .wait_until_initialized()
        .await
        .unwrap();
    let folder = format!("incomplete/{}", job_id.0);
    assert!(
        place.found().contains_key(&format!("{folder}/show")),
        "{:?}",
        place.found().keys()
    );
    let ended = rig.service.subscribe_finished();
    fetch_every_piece(&rig.service, job_id, &whole).await;
    let view = settled(&rig, ended, job_id).await;
    let end = place.at("complete").join("tv").join("show").to_string();
    assert_eq!(view.storage_dir.as_deref(), Some(end.as_str()));
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.storage_dir.as_deref(), Some(end.as_str()));

    let (a, b) = two_files();
    let landed = owned(&[
        ("complete/tv/show/a.bin", &a),
        ("complete/tv/show/sub/b.bin", &b),
    ]);
    assert_eq!(place.files(), landed);
    let found = place.found();
    assert!(!found.contains_key(&folder), "{:?}", found.keys());
    assert!(found.contains_key("incomplete"));
    assert_eq!(
        upload_read(&rig.service, job_id).await.unwrap(),
        whole[..PIECE]
    );
    rig.service.stop().await;
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_file_completes_on_a_share() {
    a_torrent_file_completes_out_of_the_incomplete_folder(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_file_completes_on_this_machine() {
    a_torrent_file_completes_out_of_the_incomplete_folder(Place::here()).await;
}

// A move to the save folder that cannot be recorded puts the torrent's folder
// back, where it seeds from, and the next start moves it.
async fn a_folder_whose_move_is_not_recorded_goes_back(place: Place) {
    let rig = rig_in(&place).await;
    let (bytes, whole) = metainfo_of("show");
    let job_id = rig
        .service
        .add_opened(in_tv(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    let seams = Arc::clone(&rig.service.inner.holds.seams);
    seams.move_record_fails.store(true, Ordering::Release);
    let mut ended = rig.service.subscribe_finished();
    fetch_every_piece(&rig.service, job_id, &whole).await;
    // Its end is raised once the move has failed.
    while ended.recv().await.unwrap().job_id != job_id {}
    assert!(!seams.move_record_fails.load(Ordering::Acquire));
    let (a, b) = two_files();
    let folder = format!("incomplete/{}", job_id.0);
    let back = owned(&[
        (&format!("{folder}/show/a.bin"), &a),
        (&format!("{folder}/show/sub/b.bin"), &b),
    ]);
    assert_eq!(place.files(), back);
    assert!(!place.found().contains_key("complete/tv/show"));
    assert_eq!(
        upload_read(&rig.service, job_id).await.unwrap(),
        whole[..PIECE]
    );
    rig.service.stop().await;

    let again = service_in(&place, &rig.db, rig.dir.path(), &rig.routes, job_env()).await;
    let end = place.at("complete").join("tv").join("show").to_string();
    view_once(&again, job_id, |view| {
        view.storage_dir.as_deref() == Some(end.as_str())
    })
    .await;
    again.stop().await;
    let landed = owned(&[
        ("complete/tv/show/a.bin", &a),
        ("complete/tv/show/sub/b.bin", &b),
    ]);
    assert_eq!(place.files(), landed);
    assert!(!place.found().contains_key(&folder));
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.move_to, None);
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_goes_back_on_a_share() {
    a_folder_whose_move_is_not_recorded_goes_back(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_goes_back_on_this_machine() {
    a_folder_whose_move_is_not_recorded_goes_back(Place::here()).await;
}

// The metainfo and every byte come from a peer, through the session.
async fn a_magnet_is_fetched_from_a_peer(place: Place) {
    let (a, b) = two_files();
    let whole = [a.as_slice(), &b].concat();
    // Not private: metadata of a private torrent is served to no peer.
    let files = [("a.bin", a.as_slice()), ("sub/b.bin", b.as_slice())];
    let bytes = metainfo("link", &files, PIECE, false);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &bytes, &files).await;
    let peer = seeding.listen_addr().unwrap();

    let rig = rig_in(&place).await;
    let hash = parse(&bytes).unwrap().hashes.v1.unwrap().as_string();
    let ended = rig.service.subscribe_finished();
    let job_id = rig
        .service
        .add(request(AddSource::Magnet(format!(
            "magnet:?xt=urn:btih:{hash}&x.pe={peer}"
        ))))
        .await
        .unwrap();
    rig.service.fetches_ended(1).await;
    handle_of(&rig.service, job_id)
        .await
        .wait_until_completed()
        .await
        .unwrap();
    let view = settled(&rig, ended, job_id).await;
    let end = place.at("complete").join("link").to_string();
    assert_eq!(view.storage_dir.as_deref(), Some(end.as_str()));
    let landed = owned(&[("complete/link/a.bin", &a), ("complete/link/sub/b.bin", &b)]);
    assert_eq!(place.files(), landed);
    seeding.stop().await;
    rig.service.stop().await;
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_completes_on_a_share() {
    a_magnet_is_fetched_from_a_peer(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_completes_on_this_machine() {
    a_magnet_is_fetched_from_a_peer(Place::here()).await;
}

async fn checked(service: &TorrentService, job_id: JobId) {
    let mut judged = service.inner.checks_judged.subscribe();
    let at = *judged.borrow_and_update();
    service.recheck(job_id).await.unwrap();
    judged.wait_for(|judged| *judged > at).await.unwrap();
}

// A recheck of a complete torrent finds every piece, one after its file was
// damaged finds the piece gone, and a restart between them reads the same
// files where the torrent's row says they are.
async fn a_complete_torrent_is_rechecked_and_restarted(place: Place) {
    let rig = rig_in(&place).await;
    let (job_id, whole) = completed(&rig, "show").await;
    let before = place.files();
    checked(&rig.service, job_id).await;
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(
        (view.state, view.have_bytes),
        (TorrentState::Seeding, whole.len() as u64)
    );
    rig.service.stop().await;

    let again = service_in(&place, &rig.db, rig.dir.path(), &rig.routes, job_env()).await;
    again.tick().await;
    again.restored().await;
    view_once(&again, job_id, |view| {
        view.state == TorrentState::Seeding && view.have_bytes == whole.len() as u64
    })
    .await;
    assert_eq!(upload_read(&again, job_id).await.unwrap(), whole[..PIECE]);
    assert_eq!(place.files(), before);

    let mut damaged = two_files().0;
    damaged[PIECE + 100] ^= 0xff;
    place.put("complete/tv/show/a.bin", &damaged);
    checked(&again, job_id).await;
    assert_eq!(
        again.torrent(job_id).await.unwrap().have_bytes,
        (whole.len() - PIECE) as u64
    );
    again.stop().await;
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recheck_reads_the_files_on_a_share() {
    a_complete_torrent_is_rechecked_and_restarted(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recheck_reads_the_files_on_this_machine() {
    a_complete_torrent_is_rechecked_and_restarted(Place::here()).await;
}

// A torrent placed in `from` moves to `to` and on to another folder there:
// its files go, its row follows, and it reads from the new place.
async fn a_placed_torrent_is_relocated(from: &Place, to: &Place) {
    // Nothing is fetched, and an incomplete folder would be looked in first.
    let rig = rig_in(to).await;
    let mut settings = rig.service.settings();
    settings.torrent.incomplete_dir = None;
    rig.service.set_settings(settings).await;
    let (bytes, whole) = metainfo_of("moving");
    let (a, b) = two_files();
    from.put("flat/a.bin", &a);
    from.put("flat/sub/b.bin", &b);
    let (job_id, before) = completed_placed(
        &rig,
        bytes,
        Placement {
            save_path: Some(from.at("flat").to_string()),
            layout: Some(ContentLayout::NoSubfolder),
            ..Placement::default()
        },
    )
    .await;
    assert_eq!(before.have_bytes, whole.len() as u64);

    for name in ["moved/here", "again"] {
        let end = to.at(name).to_string();
        rig.service.set_location(job_id, end.clone()).await.unwrap();
        let landed = owned(&[
            (&format!("{name}/a.bin"), &a),
            (&format!("{name}/sub/b.bin"), &b),
        ]);
        assert_eq!(to.files(), landed);
        let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
        assert_eq!(stored.files_dir.as_deref(), Some(end.as_str()));
        assert_eq!(stored.save_path.as_deref(), Some(end.as_str()));
        let view = rig.service.torrent(job_id).await.unwrap();
        assert_eq!(
            (view.state, view.have_bytes),
            (TorrentState::Seeding, whole.len() as u64)
        );
        assert_eq!(
            upload_read(&rig.service, job_id).await.unwrap(),
            whole[..PIECE]
        );
    }
    assert!(!from.files().keys().any(|at| at.starts_with("flat/")));
    rig.service.stop().await;
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moves_from_this_machine_to_a_share_and_within_it() {
    a_placed_torrent_is_relocated(&Place::here(), &Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moves_from_a_share_to_this_machine() {
    a_placed_torrent_is_relocated(&Place::share(), &Place::here()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moves_within_a_share() {
    let share = Place::share();
    a_placed_torrent_is_relocated(&share, &share).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moves_within_this_machine() {
    let here = Place::here();
    a_placed_torrent_is_relocated(&here, &here).await;
}

// A file and a folder take the names they are given where they are, are
// read there, and go at those names when the torrent goes with its files.
// What the torrent never listed stays.
async fn names_are_given_and_the_files_deleted(place: Place) {
    let rig = rig_in(&place).await;
    let (job_id, whole) = completed(&rig, "show").await;
    let (a, b) = two_files();
    rig.service
        .rename_file(job_id, 0, "deep/first.bin")
        .await
        .unwrap();
    rig.service
        .rename_folder(job_id, "sub", "under")
        .await
        .unwrap();
    let named = owned(&[
        ("complete/tv/show/deep/first.bin", &a),
        ("complete/tv/show/under/b.bin", &b),
    ]);
    assert_eq!(place.files(), named);
    assert_eq!(
        upload_read(&rig.service, job_id).await.unwrap(),
        whole[..PIECE]
    );

    place.put("complete/tv/show/under/theirs.txt", b"theirs");
    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(
        place.files(),
        owned(&[("complete/tv/show/under/theirs.txt", b"theirs")])
    );
    let found = place.found();
    assert!(!found.contains_key("complete/tv/show/deep"));

    // With nothing of another's in it, its folder goes with it, and the
    // category's stays.
    let (job_id, _) = completed(&rig, "other").await;
    rig.service.remove(job_id, true).await.unwrap();
    let found = place.found();
    assert!(!found.contains_key("complete/tv/other"));
    assert!(found.contains_key("complete/tv"));
    rig.service.stop().await;
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_on_a_share_are_renamed_and_deleted() {
    names_are_given_and_the_files_deleted(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_on_this_machine_are_renamed_and_deleted() {
    names_are_given_and_the_files_deleted(Place::here()).await;
}

// A completed torrent of two files a share does not take the names of.
async fn completed_of_refused_names(rig: &Rig) -> (JobId, Vec<u8>) {
    let (a, b) = two_files();
    let files: &[(&str, &[u8])] = &[("a:b?.mkv", &a), ("sub./b.dat", &b)];
    let whole = [a.clone(), b.clone()].concat();
    let job_id = rig
        .service
        .add_opened(in_tv(AddSource::Metainfo(metainfo(
            "show", files, PIECE, true,
        ))))
        .await
        .unwrap();
    let ended = rig.service.subscribe_finished();
    fetch_every_piece(&rig.service, job_id, &whole).await;
    settled(rig, ended, job_id).await;
    (job_id, whole)
}

// The names its files are shown by, and those its metainfo has.
async fn names_shown(service: &TorrentService, job_id: JobId) -> Vec<(String, Option<String>)> {
    let view = service.torrent(job_id).await.unwrap();
    let files = view.files.into_iter();
    files.map(|file| (file.path, file.original)).collect()
}

// Names a share does not keep are cleaned from the add on, stay so over a
// restart, and are not given back by a rename. A torrent stored without them,
// as before they were cleaned, keeps its metainfo's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn names_a_share_does_not_keep_are_cleaned_as_a_torrent_is_added() {
    let place = Place::share();
    let rig = rig_in(&place).await;
    let (job_id, whole) = completed_of_refused_names(&rig).await;
    let (a, b) = two_files();
    let there = owned(&[
        ("complete/tv/show/a_b_.mkv", &a),
        ("complete/tv/show/sub/b.dat", &b),
    ]);
    assert_eq!(place.files(), there);
    // A Windows host cleans the names as it reads the metainfo, by its own
    // rules, so no file has another name there.
    let original = |name: &str| (!cfg!(windows)).then(|| name.to_owned());
    let names = vec![
        ("a_b_.mkv".to_owned(), original("a:b?.mkv")),
        ("sub/b.dat".to_owned(), original("sub./b.dat")),
    ];
    assert_eq!(names_shown(&rig.service, job_id).await, names);
    let code = |renamed: Result<(), ActionError>| match renamed {
        Err(ActionError::Rename(refusal)) => Some(refusal.code),
        _ => None,
    };
    assert_eq!(
        code(rig.service.rename_file(job_id, 0, "a:b?.mkv").await),
        Some(RenameCode::InvalidName)
    );
    assert_eq!(
        code(rig.service.rename_folder(job_id, "sub", "sub.").await),
        Some(RenameCode::InvalidName)
    );
    assert_eq!(
        code(
            rig.service
                .rename_root_folder_as(CallerScope::Admin, job_id, "show?")
                .await
        ),
        Some(RenameCode::InvalidName)
    );
    assert_eq!(place.files(), there);
    rig.service.stop().await;

    let again = service_in(&place, &rig.db, rig.dir.path(), &rig.routes, job_env()).await;
    again.tick().await;
    again.restored().await;
    assert_eq!(names_shown(&again, job_id).await, names);
    assert_eq!(upload_read(&again, job_id).await.unwrap(), whole[..PIECE]);
    again.stop().await;

    let _ = rig
        .db
        .record_torrent_rename(job_id, &[(0, None), (1, None)], &[])
        .unwrap();
    let older = service_in(&place, &rig.db, rig.dir.path(), &rig.routes, job_env()).await;
    // The names as the host reads them, which on Windows are clean already.
    let read = if cfg!(windows) {
        ["a_b_.mkv", "sub/b.dat"]
    } else {
        ["a:b?.mkv", "sub./b.dat"]
    };
    assert_eq!(
        names_shown(&older, job_id).await,
        read.map(|name| (name.to_owned(), None))
    );
    older.stop().await;
}

// The same torrent on this machine keeps its names, until it moves to a
// share: its files take there the names the share keeps.
#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moved_to_a_share_takes_the_names_it_keeps() {
    let (here, share) = (Place::here(), Place::share());
    let rig = rig_in(&here).await;
    let (job_id, whole) = completed_of_refused_names(&rig).await;
    let (a, b) = two_files();
    assert_eq!(
        here.files(),
        owned(&[
            ("complete/tv/show/a:b?.mkv", &a),
            ("complete/tv/show/sub./b.dat", &b),
        ])
    );
    let end = share.at("moved").to_string();
    rig.service.set_location(job_id, end).await.unwrap();
    assert_eq!(
        share.files(),
        owned(&[("moved/show/a_b_.mkv", &a), ("moved/show/sub/b.dat", &b)])
    );
    assert!(here.files().is_empty());
    assert_eq!(
        names_shown(&rig.service, job_id).await,
        [
            ("a_b_.mkv".to_owned(), Some("a:b?.mkv".to_owned())),
            ("sub/b.dat".to_owned(), Some("sub./b.dat".to_owned())),
        ]
    );
    assert_eq!(
        upload_read(&rig.service, job_id).await.unwrap(),
        whole[..PIECE]
    );
    rig.service.stop().await;
}

// One whose files another torrent lists too cannot take the names the share
// keeps: the move is refused, typed, and both stay as they were.
#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_whose_files_cannot_be_renamed_for_a_share_is_not_moved() {
    let (here, share) = (Place::here(), Place::share());
    let rig = rig_in(&here).await;
    let (job_id, whole) = completed_of_refused_names(&rig).await;
    let (a, b) = two_files();
    let files: &[(&str, &[u8])] = &[("a:b?.mkv", &a), ("sub./b.dat", &b)];
    rig.service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(here.at("complete").join("tv").to_string()),
                layout: Some(ContentLayout::Original),
                seed_mode: true,
                ..Placement::default()
            },
            ..in_tv(AddSource::Metainfo(metainfo("show", files, PIECE, false)))
        })
        .await
        .unwrap();
    let (before, names) = (here.files(), names_shown(&rig.service, job_id).await);

    let end = share.at("moved").to_string();
    let refused = rig.service.set_location(job_id, end).await.unwrap_err();
    let ActionError::Rename(refusal) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(refusal.code, RenameCode::SharedFile);
    assert_eq!(here.files(), before);
    assert_eq!(share.files(), BTreeMap::new());
    assert_eq!(names_shown(&rig.service, job_id).await, names);
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    let at = here.at("complete").join("tv").join("show").to_string();
    assert_eq!(stored.storage_dir.as_deref(), Some(at.as_str()));
    assert_eq!(
        upload_read(&rig.service, job_id).await.unwrap(),
        whole[..PIECE]
    );
    rig.service.stop().await;
}

// A link on a share where one of the torrent's files was goes as a link, and
// one where a folder of it was is not entered by a removal with its files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_on_a_share_never_goes_through_a_link() {
    let place = Place::share();
    let rig = rig_in(&place).await;
    let (job_id, _) = completed(&rig, "show").await;
    place.put("theirs/a.bin", b"theirs");
    place.put("theirs/b.bin", b"theirs");
    place.replace_with_link("complete/tv/show/a.bin", "theirs/a.bin");
    place.replace_with_link("complete/tv/show/sub", "theirs");
    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(
        place.files(),
        owned(&[("theirs/a.bin", b"theirs"), ("theirs/b.bin", b"theirs")])
    );
    let found = place.found();
    assert!(!found.contains_key("complete/tv/show/a.bin"));
    assert!(found.contains_key("complete/tv/show/sub"));
    rig.service.stop().await;
}

// The part of a piece that is a file's nobody wants is kept beside the
// torrent's files. A restart that wants the file has that part from there,
// fetches the rest, and leaves the torrent's files alone.
async fn an_unwanted_files_share_of_a_piece_is_kept(place: Place) {
    use FilePriority::*;
    let (a, b) = two_files();
    let files = [("a.bin", a.as_slice()), ("sub/b.bin", b.as_slice())];
    let (bytes, whole) = metainfo_of("show");
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &bytes, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let url = tracker(peer).await;

    let rig = rig_in(&place).await;
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..in_tv(AddSource::Metainfo(bytes))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service
        .set_file_priorities(job_id, &[(0, Ignored)])
        .await
        .unwrap();
    rig.service.resume(job_id).await.unwrap();
    handle_of(&rig.service, job_id)
        .await
        .wait_until_completed()
        .await
        .unwrap();
    rig.service.stop().await;
    let held = place.files();
    assert!(held.values().any(|bytes| *bytes == b), "{:?}", held.keys());
    // The other file is there under the name of what keeps its part.
    assert!(!held.keys().any(|at| at.ends_with("a.bin")));
    assert_eq!(held.len(), 2, "{:?}", held.keys());

    let again = service_in(&place, &rig.db, rig.dir.path(), &rig.routes, job_env()).await;
    again
        .set_file_priorities(job_id, &[(0, Normal)])
        .await
        .unwrap();
    again.tick().await;
    again.restored().await;
    handle_of(&again, job_id)
        .await
        .wait_until_completed()
        .await
        .unwrap();
    again.stop().await;
    seeding.stop().await;
    let landed = place.files();
    let whole_file = |name: &str, bytes: &[u8]| {
        landed
            .iter()
            .any(|(at, held)| at.ends_with(name) && held == bytes)
    };
    assert!(whole_file("a.bin", &a) && whole_file("sub/b.bin", &b));
    nothing_was_written_here(&rig, &whole);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn side_pieces_are_kept_on_a_share() {
    an_unwanted_files_share_of_a_piece_is_kept(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn side_pieces_are_kept_on_this_machine() {
    an_unwanted_files_share_of_a_piece_is_kept(Place::here()).await;
}

// A torrent's archive is unpacked in the working root, and its file is
// placed beside the torrent's own.
async fn an_archive_is_unpacked(place: Place) {
    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig_in(&place).await;
    let files: [(&str, &[u8]); 1] = [("set.rar", archive)];
    let bytes = metainfo("set", &files, 128, true);
    let job_id = rig
        .service
        .add_opened(in_tv(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    let ended = rig.service.subscribe_finished();
    fetch_every_piece(&rig.service, job_id, archive).await;
    settled(&rig, ended, job_id).await;
    let outputs = rig.db.torrent_outputs(job_id).unwrap();
    assert_eq!(outputs.len(), 1);
    let found = place.files();
    assert_eq!(
        found.get("complete/tv/set/set.rar").map(Vec::as_slice),
        Some(&archive[..])
    );
    assert!(
        found.contains_key(&format!("complete/tv/set/{}", outputs[0])),
        "{:?}",
        found.keys()
    );
    rig.service.remove(job_id, true).await.unwrap();
    assert!(place.files().is_empty(), "{:?}", place.found().keys());
    rig.service.stop().await;
    assert!(!Path::new("/smb").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_is_unpacked_onto_a_share() {
    an_archive_is_unpacked(Place::share()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_is_unpacked_onto_this_machine() {
    an_archive_is_unpacked(Place::here()).await;
}

// A removal with its files marked before a crash is finished at the start,
// on the share.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_on_a_share_is_finished_at_a_start() {
    let place = Place::share();
    let rig = rig_in(&place).await;
    let (job_id, _) = completed(&rig, "show").await;
    rig.service.stop().await;
    rig.db.mark_torrent_retiring(job_id, true).unwrap();
    let (db, work) = (rig.db.clone(), place.at("work"));
    let finished = tokio::task::spawn_blocking(move || finish_retiring(&db, &work))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(finished.len(), 1);
    assert!(place.files().is_empty());
    assert!(!place.found().contains_key("complete/tv/show"));
}

// A place on a share is one place however its folder's name ends, a
// relative one is under the share's folder, and a text that names no share
// is the path on this machine it always was.
#[test]
fn a_place_named_on_a_share_has_one_spelling() {
    use crate::torrents::service::intake::named_place;

    let place = named_place("/smb/nas/Media/tv").unwrap();
    assert!(place.share_key().is_some());
    assert_eq!(named_place("/smb/nas/Media/tv/").unwrap(), place);
    let root = named_place("/smb/nas/Media/").unwrap();
    assert_eq!(root.to_string(), "/smb/nas/Media");
    assert!(named_place("/smb/nas/Media/a/../b").is_err());
    for local in ["/smb", "/smb/nas", "/data/tv/"] {
        assert_eq!(named_place(local).unwrap(), Location::local(local));
        assert_eq!(named_place(local).unwrap().to_string(), local);
    }

    let placed = |save: &str| {
        let placement = Placement {
            save_path: Some(save.to_owned()),
            ..Placement::default()
        };
        absolute_placement(&placement, &place).save_path.unwrap()
    };
    assert_eq!(placed("shows"), "/smb/nas/Media/tv/shows");
    assert_eq!(placed("/smb/nas/Media/other"), "/smb/nas/Media/other");
}

// The scripts of a torrent in `place`, of either client's style, start and
// are told `kind` and the torrent's folder as it is written. They run in the
// folder that holds it when that is on this machine, else in Weaver's data
// folder, or where confined and not let write there, in a folder of their
// own.
#[cfg(unix)]
async fn a_torrents_scripts_are_told_where_it_is(place: Place, kind: &str) {
    use std::os::unix::fs::PermissionsExt;

    use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
    use crate::post_processing::model::{QueueEvent, ScriptEventLabel};
    use crate::post_processing::settings::PostProcessingSettingsQueries;

    let data = tempfile::tempdir().unwrap();
    let rig = rig_on(
        &place,
        JobEnv {
            script_dirs: ScriptDirs {
                data: Some(data.path().to_path_buf()),
                intermediate: None,
                complete: Some(place.at("complete")),
            },
            ..job_env()
        },
    )
    .await;
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    let out = rig.dir.path().join("told");
    let supervisor = rig.db.tag_reporting_queue_script_for_test(&out);
    let (job_id, _) = completed(&rig, "show").await;
    rig.db.admitted_so_far().await;

    let folder = place.at("complete").join("tv");
    let content = folder.join("show");
    use crate::post_processing::confinement::worked_in;
    let data_dir = data.path().canonicalize().unwrap();
    let runs_in = folder
        .local_path()
        .unwrap_or(data.path())
        .canonicalize()
        .unwrap();
    let told = format!("{kind}\n{folder}\n{content}");
    let script = rig
        .db
        .post_processing_script_directory()
        .unwrap()
        .join("queue.sh");
    let report = out.join("report");
    let mut downloaded = rig
        .db
        .queued_script_events(QueueEvent::TorrentDownloaded)
        .remove(0);
    assert_eq!(downloaded.job_id, Some(job_id.0));
    for header in ["", "### NZBGET QUEUE SCRIPT ###\n"] {
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\n{header}printf '%s\\n' \"$WEAVER_DIRECTORY_KIND\" \"$WEAVER_DIRECTORY\" \"$NZBNA_DIRECTORY\" \"$(pwd -P)\" > '{}'\n",
                report.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let results = crate::post_processing::events::run_event(
            &rig.db,
            &mut downloaded,
            "where-it-is",
            None,
            Some(supervisor.clone()),
        )
        .await
        .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(
            downloaded.event,
            ScriptEventLabel::Queue(QueueEvent::TorrentDownloaded)
        );
        let reported =
            std::fs::read_to_string(&report).unwrap_or_else(|error| panic!("{error}: {results:?}"));
        let (reported, cwd) = reported.trim_end().rsplit_once('\n').unwrap();
        assert_eq!(reported, told, "{header}");
        assert!(
            worked_in(Path::new(cwd), &runs_in, &data_dir),
            "{header}: {cwd}"
        );
        std::fs::remove_file(&report).unwrap();
    }
    rig.service.stop().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrents_scripts_run_and_are_told_it_is_on_a_share() {
    a_torrents_scripts_are_told_where_it_is(Place::share(), "share").await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrents_scripts_run_and_are_told_it_is_on_this_machine() {
    a_torrents_scripts_are_told_where_it_is(Place::here(), "local").await;
}
