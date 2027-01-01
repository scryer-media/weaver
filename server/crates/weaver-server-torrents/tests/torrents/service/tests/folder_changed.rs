// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceTorrentHistoryListsInternalQueries;
use crate::torrents::service::cause::InvalidCause;
use crate::torrents::status::{Stated, StopCause};
use crate::torrents::store::TorrentStore;
use std::os::unix::fs::symlink;
use weaver_server_auth::auth::CallerScope;
use weaver_server_torrent_store::torrents::service::{folder_changed, history_leads_elsewhere};

const WHOLE: [u8; 3000] = [1; 3000];

// The folder torrents are saved in is exchanged for a link to another, which
// holds `files`. Where it led, and where it leads.
fn exchanged(dir: &Path, files: &[(&str, &[u8])]) -> (PathBuf, PathBuf) {
    let complete = dir.join("complete");
    let [first, second] = ["first", "second"].map(|name| dir.join(name));
    for (name, bytes) in files {
        let at = second.join(name);
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::write(at, bytes).unwrap();
    }
    std::fs::create_dir_all(&second).unwrap();
    if complete.is_symlink() {
        std::fs::remove_file(&complete).unwrap();
    } else {
        std::fs::rename(&complete, &first).unwrap();
    }
    symlink(&second, &complete).unwrap();
    (first, second)
}

// `exchanged`, with nothing of theirs left open.
async fn exchange(
    service: &TorrentService,
    dir: &Path,
    files: &[(&str, &[u8])],
) -> (PathBuf, PathBuf) {
    let places = exchanged(dir, files);
    for torrent in service.inner.live.lock().await.values() {
        if let Some(store) = &torrent.store {
            store.files().release();
        }
    }
    places
}

async fn store_of(service: &TorrentService, job_id: JobId) -> Arc<TorrentStore> {
    let live = service.inner.live.lock().await;
    Arc::clone(live[&job_id].store.as_ref().unwrap())
}

// The first bytes of its first file, read as an upload of them is.
async fn read_first(service: &TorrentService, job_id: JobId) -> anyhow::Result<[u8; 1024]> {
    let live = service.inner.live.lock().await;
    let torrent = &live[&job_id];
    let storage = PieceStorage::new(
        Arc::clone(torrent.layout.as_ref().unwrap()),
        torrent.intake.clone().unwrap() as Arc<dyn Pieces>,
        service.resident(job_id),
    );
    let mut block = [0; 1024];
    storage.pread_exact(0, 0, &mut block)?;
    Ok(block)
}

fn says_changed(view: &TorrentView) -> bool {
    view.state == TorrentState::Stopped
        && view.stop_cause == Some(StopCause::FolderChanged)
        && view.stated == Some(Stated::FolderChanged)
}

// Once it is stopped for its folder and in no session: it reads stopped from
// when the exchange is met, and a settle then takes it out.
async fn held(service: &TorrentService, job_id: JobId) {
    let mut settles = service.inner.settled.subscribe();
    loop {
        settles.borrow_and_update();
        let attached = service.inner.live.lock().await[&job_id].attached.is_some();
        if !attached && says_changed(&service.torrent(job_id).await.unwrap()) {
            return;
        }
        settles.changed().await.unwrap();
    }
}

// Its folder exchanged and the exchange met by a read.
async fn met(rig: &Rig, job_id: JobId, files: &[(&str, &[u8])]) -> (PathBuf, PathBuf) {
    let places = exchange(&rig.service, rig.dir.path(), files).await;
    assert!(read_first(&rig.service, job_id).await.is_err());
    held(&rig.service, job_id).await;
    places
}

fn leads(db: &Database, job_id: JobId) -> Option<PathBuf> {
    let row = db.get_torrent(job_id).unwrap().unwrap();
    row.resolved_dir.map(PathBuf::from)
}

// Once the torrent's row says its folder leads where its path does now.
async fn recorded(service: &TorrentService, db: &Database, job_id: JobId) -> PathBuf {
    let mut settles = service.inner.settled.subscribe();
    service.inner.signal.look(job_id);
    settles
        .wait_for(|_| {
            let row = db.get_torrent(job_id).unwrap().unwrap();
            let dir = row.files_dir.or(row.storage_dir).unwrap();
            let now = std::fs::canonicalize(dir).ok();
            now.is_some() && now == row.resolved_dir.map(PathBuf::from)
        })
        .await
        .unwrap();
    leads(db, job_id).unwrap()
}

async fn stopped(rig: &Rig) -> TorrentService {
    rig.service.stop().await;
    rig.db.prune_orphan_active_state(JobId(u64::MAX)).unwrap();
    service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock())
}

// How many bytes of the torrent its session's check found.
async fn checked(service: &TorrentService, job_id: JobId) -> u64 {
    service.opened(job_id).await;
    let handle = handle_of(service, job_id).await;
    handle.wait_until_initialized().await.unwrap();
    handle.stats().progress_bytes
}

// A read for a peer that finds the save folder exchanged serves nothing, and
// the torrent leaves its session: its tracker hears one `stopped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_from_an_exchanged_folder_stops_the_torrent() {
    let mut seeded = seeded().await;
    let (service, job_id) = (&seeded.rig.service, seeded.job_id);
    seeded
        .answered
        .wait_for(|heard| heard.iter().any(|(event, _)| *event == Told::Completed))
        .await
        .unwrap();
    announces_answered(service, job_id).await;
    let before = seeded.answered.borrow().len();
    // The same bytes there are not taken for its own.
    let data = std::fs::read(seeded.rig.dir.path().join("complete/set/set/a.bin")).unwrap();
    met(&seeded.rig, job_id, &[("set/set/a.bin", &data)]).await;
    service.stop().await;
    let heard: Vec<Told> = seeded.answered.borrow()[before..]
        .iter()
        .map(|(event, _)| *event)
        .collect();
    assert_eq!(heard, [Told::Stopped]);
    seeded.seeder.stop().await;
}

// A piece that comes in is written in neither folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_piece_for_an_exchanged_folder_is_written_nowhere() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let piece = [1_u8; 1024];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set",
            &[("sub/a.bin", &piece)],
            1024,
            false,
        ))))
        .await
        .unwrap();
    let _ = handle_of(&rig.service, job_id)
        .await
        .wait_until_initialized()
        .await;
    let made = rig.dir.path().join("complete/set");
    assert!(made.is_dir(), "its folder is made as it is added");
    recorded(&rig.service, &rig.db, job_id).await;
    let (first, second) = exchange(&rig.service, rig.dir.path(), &[]).await;
    {
        let live = rig.service.inner.live.lock().await;
        let torrent = &live[&job_id];
        let storage = PieceStorage::new(
            Arc::clone(torrent.layout.as_ref().unwrap()),
            torrent.intake.clone().unwrap() as Arc<dyn Pieces>,
            rig.service.resident(job_id),
        );
        let index = Lengths::new(1024, 1024)
            .unwrap()
            .try_validate_piece_index(0)
            .unwrap();
        assert!(storage.reserve_piece(index, &Arc::default()));
        // The write is the writer's: what it came to is the torrent's state.
        let _ = storage
            .pwrite_all(0, 0, &piece)
            .and_then(|()| storage.on_piece_completed(index));
    }
    held(&rig.service, job_id).await;
    assert_eq!(names_in(&second), Vec::<String>::new());
    assert_eq!(files_under(&first), Vec::<PathBuf>::new());
    rig.service.stop().await;
}

// No file of an exchanged folder is handed out, live or from history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_file_of_an_exchanged_folder_is_found() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, _) = with_every_piece(&rig).await;
    let (other, _) = with_every_piece_of(&rig, "other", 2).await;
    rig.service.remove(other, false).await.unwrap();
    let live = || rig.service.listed_file(job_id, "set/a.bin".to_owned());
    let past = || rig.db.history_file_named(other, "other/a.bin").unwrap();
    assert!(live().await.unwrap().is_some());
    let (root, _) = past().unwrap();

    let files: [(&str, &[u8]); 2] = [("set/set/a.bin", &WHOLE), ("other/other/a.bin", &[2; 3000])];
    exchange(&rig.service, rig.dir.path(), &files).await;
    assert_eq!(live().await.unwrap(), None);
    assert_eq!(past(), None);
    // A row from before where a folder led was kept is taken as it is.
    assert!(!folder_changed(&root, None));
    held(&rig.service, job_id).await;
    rig.service.stop().await;
}

// An exchange made while nothing ran is found at the start: the torrent joins
// no session, and its tracker hears nothing. A start of it changes nothing. A
// recheck seeds what it finds in the folder there is now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_exchanged_while_stopped_holds_the_torrent_until_a_recheck() {
    let seeded = seeded().await;
    let job_id = seeded.job_id;
    recorded(&seeded.rig.service, &seeded.rig.db, job_id).await;
    let file = seeded.rig.dir.path().join("complete/set/set/a.bin");
    let mut data = std::fs::read(file).unwrap();
    data[16_384..].fill(0);
    let again = stopped(&seeded.rig).await;
    let (_, second) = exchange(&again, seeded.rig.dir.path(), &[("set/set/a.bin", &data)]).await;
    let before = seeded.answered.borrow().len();
    reopen(&again).await;
    held(&again, job_id).await;
    again.resume(job_id).await.unwrap();
    again.opened(job_id).await;
    held(&again, job_id).await;
    assert_eq!(seeded.answered.borrow().len(), before);
    assert_eq!(
        std::fs::read(second.join("set/set/a.bin")).unwrap(),
        data,
        "nothing wrote there"
    );

    seeded.seeder.stop().await;
    again.recheck(job_id).await.unwrap();
    assert_eq!(checked(&again, job_id).await, 16_384);
    assert!(!says_changed(&again.torrent(job_id).await.unwrap()));
    assert_eq!(
        leads(&seeded.rig.db, job_id),
        Some(std::fs::canonicalize(second.join("set")).unwrap())
    );
    again.stop().await;
}

// A check under way that meets the exchange ends, and says nothing of what it
// read: its tracker hears no `started` and no `completed` of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_of_an_exchanged_folder_ends_and_announces_nothing() {
    let mut seeded = seeded().await;
    let (service, job_id) = (&seeded.rig.service, seeded.job_id);
    seeded
        .answered
        .wait_for(|heard| heard.iter().any(|(event, _)| *event == Told::Completed))
        .await
        .unwrap();
    announces_answered(service, job_id).await;
    let before = seeded.answered.borrow().len();
    exchange(service, seeded.rig.dir.path(), &[]).await;
    let (session, handle) = {
        let live = service.inner.live.lock().await;
        let attached = live[&job_id].attached.as_ref().unwrap();
        (Arc::clone(&attached.session), Arc::clone(&attached.handle))
    };
    session.force_recheck(&handle).await.unwrap();
    held(service, job_id).await;
    service.stop().await;
    let heard = seeded.answered.borrow()[before..].to_vec();
    assert!(
        heard.iter().all(|(event, _)| *event == Told::Stopped) && heard.len() <= 1,
        "{heard:?}"
    );
    seeded.seeder.stop().await;
}

// A folder that is a link when the torrent is added is no fault, then or at a
// restart; the link exchanged for another is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_folder_reached_by_a_link_is_followed_while_the_link_stays() {
    let rig = rig(set_clock());
    let first = rig.dir.path().join("first");
    std::fs::create_dir(&first).unwrap();
    symlink(&first, rig.dir.path().join("complete")).unwrap();
    rig.service.open().await.unwrap();
    let (job_id, _) = with_every_piece(&rig).await;
    let led = recorded(&rig.service, &rig.db, job_id).await;
    assert_eq!(led, std::fs::canonicalize(first.join("set")).unwrap());
    store_of(&rig.service, job_id).await.files().release();
    assert_eq!(read_first(&rig.service, job_id).await.unwrap(), [1; 1024]);

    let again = stopped(&rig).await;
    reopen(&again).await;
    runs_with_every_piece(&again, job_id).await;
    assert_eq!(read_first(&again, job_id).await.unwrap(), [1; 1024]);
    exchange(&again, rig.dir.path(), &[("set/set/a.bin", &WHOLE)]).await;
    assert!(read_first(&again, job_id).await.is_err());
    held(&again, job_id).await;
    again.stop().await;
}

// What Weaver moves or renames itself is no fault, then or at a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_weaver_moved_is_followed_where_it_went() {
    let rig = rig(set_clock());
    let incomplete = rig.dir.path().join("incomplete");
    rig.service.open().await.unwrap();
    let mut settings = rig.service.settings();
    settings.torrent.incomplete_dir = Some(incomplete.clone());
    rig.service.set_settings(settings).await;
    let (job_id, _) = with_every_piece(&rig).await;
    // It lands in its save folder.
    view_once(&rig.service, job_id, |view| {
        view.completed_at_ms.is_some()
            && view
                .storage_dir
                .as_ref()
                .is_some_and(|dir| !Path::new(dir).starts_with(&incomplete))
    })
    .await;
    recorded(&rig.service, &rig.db, job_id).await;
    let followed = async |service: &TorrentService| {
        store_of(service, job_id).await.files().release();
        assert_eq!(read_first(service, job_id).await.unwrap(), [1; 1024]);
        let view = service.torrent(job_id).await.unwrap();
        assert!(!says_changed(&view));
        PathBuf::from(view.storage_dir.unwrap())
    };
    followed(&rig.service).await;

    let other = rig.dir.path().join("other");
    rig.service
        .set_location(job_id, other.to_string_lossy().into_owned())
        .await
        .unwrap();
    assert!(followed(&rig.service).await.starts_with(&other));
    recorded(&rig.service, &rig.db, job_id).await;
    rig.service
        .rename_root_folder_as(CallerScope::Admin, job_id, "renamed")
        .await
        .unwrap();
    followed(&rig.service).await;
    rig.service
        .rename_file(job_id, 0, "sub/b.bin")
        .await
        .unwrap();
    let dir = followed(&rig.service).await;
    let led = recorded(&rig.service, &rig.db, job_id).await;
    assert_eq!(led, std::fs::canonicalize(&dir).unwrap());

    let again = stopped(&rig).await;
    reopen(&again).await;
    runs_with_every_piece(&again, job_id).await;
    followed(&again).await;
    again.stop().await;
}

// An exchange a recheck is the first to meet is followed by that recheck.
// Its tracker hears the run before end, and then a start as any other: nothing
// moved in it yet, and left what the check did not find.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recheck_that_meets_the_exchange_follows_it() {
    const PIECE: usize = 16_384;
    let data: Vec<u8> = (0..4 * PIECE).map(|at| (at % 251) as u8).collect();
    let size = data.len() as u64;
    let files = [("set/a.bin", data.as_slice())];
    let private = metainfo("set", &files, PIECE, true);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &private, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let (url, mut announces) =
        super::completion::telling_tracker(peer, |event, counts| (event, counts)).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(private)))
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    while announces.recv().await.unwrap() != (Told::Completed, [0, size, 0]) {}
    announces_answered(&rig.service, job_id).await;
    super::unpacking::stored_complete(&rig.service, &rig.db, job_id).await;
    recorded(&rig.service, &rig.db, job_id).await;
    // What the check does not find stays short.
    seeding.stop().await;

    let found = PIECE as u64;
    let mut there = data.clone();
    there[PIECE..].fill(0xff);
    let (_, second) = exchange(&rig.service, rig.dir.path(), &[("set/set/a.bin", &there)]).await;
    rig.service.recheck(job_id).await.unwrap();
    assert_eq!(checked(&rig.service, job_id).await, found);
    assert_eq!(
        announces.recv().await.unwrap(),
        (Told::Stopped, [0, size, 0])
    );
    assert_eq!(
        announces.recv().await.unwrap(),
        (Told::Started, [0, 0, size - found])
    );
    assert!(!says_changed(&rig.service.torrent(job_id).await.unwrap()));
    assert_eq!(
        leads(&rig.db, job_id),
        Some(std::fs::canonicalize(second.join("set")).unwrap())
    );
    rig.service.stop().await;
}

// A read on an open file asks nothing of its folder. One that opens its file
// asks once which folder it is, and resolves its path only the first time in
// a run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_asks_of_its_folder_only_as_it_opens_a_file() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, _) = with_every_piece(&rig).await;
    recorded(&rig.service, &rig.db, job_id).await;
    let again = stopped(&rig).await;
    reopen(&again).await;
    runs_with_every_piece(&again, job_id).await;
    let store = store_of(&again, job_id).await;
    let folder = store.files().folder();
    read_first(&again, job_id).await.unwrap();
    let [identities, resolves] = folder.looks();
    assert_eq!(resolves, 1);
    for _ in 0..5 {
        read_first(&again, job_id).await.unwrap();
    }
    assert_eq!(folder.looks(), [identities, resolves]);
    for misses in 1..=3 {
        store.files().release();
        read_first(&again, job_id).await.unwrap();
        assert_eq!(folder.looks(), [identities + misses, resolves]);
    }
    again.stop().await;
}

// While it is held, its location is only said anew: nothing moves, and it
// stays held. Its files and its folder take no new name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_torrent_is_placed_elsewhere_with_nothing_moved() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, _) = with_every_piece(&rig).await;
    let led = recorded(&rig.service, &rig.db, job_id).await;
    let (first, second) = met(&rig, job_id, &[("set/set/a.bin", &WHOLE)]).await;
    let refused = |result: Result<(), ActionError>| {
        assert!(
            matches!(
                result,
                Err(ActionError::Invalid(InvalidCause::FolderChanged))
            ),
            "{result:?}"
        );
    };
    refused(rig.service.rename_file(job_id, 0, "b.bin").await);
    refused(
        rig.service
            .rename_root_folder_as(CallerScope::Admin, job_id, "renamed")
            .await,
    );

    let other = rig.dir.path().join("other");
    std::fs::create_dir_all(other.join("set/set")).unwrap();
    std::fs::write(other.join("set/set/a.bin"), WHOLE).unwrap();
    rig.service
        .set_location(job_id, other.to_string_lossy().into_owned())
        .await
        .unwrap();
    held(&rig.service, job_id).await;
    assert_eq!(leads(&rig.db, job_id), Some(led));
    for dir in [&first, &second] {
        assert_eq!(std::fs::read(dir.join("set/set/a.bin")).unwrap(), WHOLE);
    }
    rig.service.recheck(job_id).await.unwrap();
    assert_eq!(checked(&rig.service, job_id).await, 3000);
    assert_eq!(
        leads(&rig.db, job_id),
        Some(std::fs::canonicalize(other.join("set")).unwrap())
    );
    rig.service.stop().await;
}

// The same for one whose files are in a folder it shares.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_torrent_in_a_shared_folder_is_placed_elsewhere_with_nothing_moved() {
    let (metainfo, data) = placed_torrent();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("complete/flat");
    std::fs::create_dir_all(&save).unwrap();
    std::fs::write(save.join("a.bin"), &data).unwrap();
    let (job_id, _) = completed_placed(
        &rig,
        metainfo,
        Placement {
            save_path: Some(save.to_string_lossy().into_owned()),
            layout: Some(ContentLayout::NoSubfolder),
            ..Placement::default()
        },
    )
    .await;
    let led = recorded(&rig.service, &rig.db, job_id).await;
    let (first, second) = met(&rig, job_id, &[("flat/a.bin", &data)]).await;
    let other = rig.dir.path().join("other");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("a.bin"), &data).unwrap();
    let to = other.to_string_lossy().into_owned();
    rig.service.set_location(job_id, to.clone()).await.unwrap();
    held(&rig.service, job_id).await;
    assert_eq!(leads(&rig.db, job_id), Some(led));
    let row = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(row.files_dir, Some(to));
    for dir in [&first, &second] {
        assert_eq!(std::fs::read(dir.join("flat/a.bin")).unwrap(), data);
    }
    rig.service.recheck(job_id).await.unwrap();
    assert_eq!(checked(&rig.service, job_id).await, data.len() as u64);
    rig.service.stop().await;
}

// A removal with its files takes none from either folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_with_files_leaves_an_exchanged_folder_alone() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, _) = with_every_piece(&rig).await;
    recorded(&rig.service, &rig.db, job_id).await;
    let (first, second) = met(&rig, job_id, &[("set/set/a.bin", &WHOLE)]).await;
    rig.service.remove(job_id, true).await.unwrap();
    rig.service.stop().await;
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    for dir in [&first, &second] {
        assert_eq!(std::fs::read(dir.join("set/set/a.bin")).unwrap(), WHOLE);
    }
}

// Nor does one finished at a start, which says so once and names no folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_finished_at_a_start_leaves_an_exchanged_folder_alone() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, _) = with_every_piece(&rig).await;
    recorded(&rig.service, &rig.db, job_id).await;
    rig.service.stop().await;
    let (first, second) =
        exchange(&rig.service, rig.dir.path(), &[("set/set/a.bin", &WHOLE)]).await;
    rig.db.mark_torrent_retiring(job_id, true).unwrap();
    let db = rig.db.clone();
    let work = Location::local(rig.dir.path().join("work"));
    let heard = tokio::task::spawn_blocking(move || {
        let (lines, _guard) = crate::pipeline::graph::lines::Lines::capture_at(
            "weaver_server_torrent_store::torrents",
            tracing::Level::WARN,
        );
        assert_eq!(finish_retiring(&db, &work).unwrap().len(), 1);
        lines.of(
            "a removed torrent's save folder leads elsewhere than when its files were written; they stay",
        )
    })
    .await
    .unwrap();
    assert_eq!(heard.len(), 1, "{heard:?}");
    assert!(!heard[0].contains("complete"), "{heard:?}");
    for dir in [&first, &second] {
        assert_eq!(std::fs::read(dir.join("set/set/a.bin")).unwrap(), WHOLE);
    }
}

// What a torrent unpacked waits while its folder leads elsewhere: it is placed
// in neither folder, and the recheck places it in the one there is now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpacked_files_wait_for_the_recheck_of_an_exchanged_folder() {
    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set",
            &[("set.rar", archive)],
            128,
            false,
        ))))
        .await
        .unwrap();
    let mut places = None;
    fetch_pieces(&rig.service, job_id, archive, None, |torrent| {
        places = Some(exchanged(rig.dir.path(), &[("set/set.rar", archive)]));
        torrent.store.as_ref().unwrap().files().release();
    })
    .await;
    let (first, second) = places.unwrap();
    held(&rig.service, job_id).await;
    // The torrent's own has its marker beside it.
    assert_eq!(
        names_in(&first.join("set")),
        [".weaver-output-dir", "set.rar"]
    );
    assert_eq!(names_in(&second.join("set")), ["set.rar"]);
    assert!(rig.db.torrent_outputs(job_id).unwrap().is_empty());

    rig.service.recheck(job_id).await.unwrap();
    assert_eq!(checked(&rig.service, job_id).await, archive.len() as u64);
    super::unpacking::stored_complete(&rig.service, &rig.db, job_id).await;
    assert_eq!(
        std::fs::read(second.join("set/small.txt")).unwrap(),
        super::unpacking::SMALL_TXT
    );
    assert!(!first.join("set/small.txt").exists());
    rig.service.stop().await;
}

// A torrent complete in an incomplete folder that leads elsewhere by then is
// not moved to its save folder; the recheck that lets go of it moves it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_landing_from_an_exchanged_folder_waits_for_the_recheck() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let done = rig.dir.path().join("done");
    let incomplete = rig.dir.path().join("complete");
    let mut settings = rig.service.settings();
    settings.complete_dir = done.clone();
    settings.torrent.incomplete_dir = Some(incomplete.clone());
    rig.service.set_settings(settings).await;
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    let mut places = None;
    fetch_pieces(&rig.service, job_id, &WHOLE, None, |torrent| {
        let store = torrent.store.as_ref().unwrap();
        assert!(store.files().dir().lies_in(&Location::local(&incomplete)));
        let at = PathBuf::from(store.files().dir().to_string())
            .join(store.files().names()[0].as_ref().unwrap());
        let at = at.strip_prefix(&incomplete).unwrap().to_owned();
        let (first, second) = exchanged(rig.dir.path(), &[(at.to_str().unwrap(), &WHOLE)]);
        places = Some([first, second].map(|dir| dir.join(&at)));
        store.files().release();
    })
    .await;
    let [first, second] = places.unwrap();
    held(&rig.service, job_id).await;
    for file in [&first, &second] {
        assert_eq!(std::fs::read(file).unwrap(), WHOLE);
    }
    assert!(!done.join("set").exists());

    rig.service.recheck(job_id).await.unwrap();
    view_once(&rig.service, job_id, |view| {
        view.completed_at_ms.is_some()
            && view
                .storage_dir
                .as_ref()
                .is_some_and(|dir| Path::new(dir).starts_with(&done))
    })
    .await;
    assert_eq!(std::fs::read(done.join("set/set/a.bin")).unwrap(), WHOLE);
    assert!(!second.exists());
    assert!(first.exists());
    assert!(!says_changed(&rig.service.torrent(job_id).await.unwrap()));
    rig.service.stop().await;
}

// A start of every torrent looks at the folder of each, as a start of one
// does: an exchange nothing met is met there, and the start lets go of none
// held for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_of_every_torrent_meets_an_exchanged_folder() {
    let rig = rig(set_clock());
    let queue = queue();
    rig.service.publish_to(queue.clone());
    rig.service.open().await.unwrap();
    let (one, _) = with_every_piece_of(&rig, "one", 1).await;
    let (two, _) = with_every_piece_of(&rig, "two", 2).await;
    let files: [(&str, &[u8]); 2] = [("one/one/a.bin", &WHOLE), ("two/two/a.bin", &[2; 3000])];
    exchange(&rig.service, rig.dir.path(), &files).await;
    assert!(read_first(&rig.service, one).await.is_err());
    held(&rig.service, one).await;
    assert!(!says_changed(&rig.service.torrent(two).await.unwrap()));

    queue.pause_class(crate::torrents::CLASS).await.unwrap();
    queue.resume_class(crate::torrents::CLASS).await.unwrap();
    held(&rig.service, two).await;
    held(&rig.service, one).await;
    rig.service.stop().await;
}

// One line in the log says a torrent is held for its folder, whichever look
// met the exchange: a start of a stopped torrent, a load, or a read while it
// ran. It names the torrent and no folder, and the looks after it add none.
#[tokio::test]
async fn an_exchanged_folder_is_said_once_however_it_is_met() {
    const LINE: &str = "a torrent's save folder leads to another place than when its files were written; nothing is read or written there until it is rechecked";
    let (lines, _guard) = crate::pipeline::graph::lines::Lines::capture_at(
        "weaver_server_torrents::torrents",
        tracing::Level::WARN,
    );
    let said = |job_id: JobId| {
        let said = lines.of(LINE);
        assert!(
            said.iter().all(|line| !line.contains("complete")),
            "{said:?}"
        );
        said.iter()
            .filter(|line| line.contains(&format!("job_id={} ", job_id.0)))
            .count()
    };
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (stopped_one, _) = with_every_piece_of(&rig, "one", 1).await;
    let (running, _) = with_every_piece_of(&rig, "two", 2).await;
    for job_id in [stopped_one, running] {
        recorded(&rig.service, &rig.db, job_id).await;
    }
    rig.service.pause(stopped_one).await.unwrap();
    {
        let mut live = rig.service.inner.live.lock().await;
        let torrent = live.get_mut(&stopped_one).unwrap();
        rig.service.detach(torrent).await;
    }
    let files: [(&str, &[u8]); 2] = [("one/one/a.bin", &WHOLE), ("two/two/a.bin", &[2; 3000])];
    exchange(&rig.service, rig.dir.path(), &files).await;
    assert!(read_first(&rig.service, running).await.is_err());
    held(&rig.service, running).await;
    assert_eq!((said(stopped_one), said(running)), (0, 1));

    rig.service.resume(stopped_one).await.unwrap();
    held(&rig.service, stopped_one).await;
    looked_at(&rig.service, stopped_one).await;
    assert_eq!((said(stopped_one), said(running)), (1, 1));
    for job_id in [stopped_one, running] {
        rig.service.resume(job_id).await.unwrap();
        looked_at(&rig.service, job_id).await;
    }
    assert_eq!((said(stopped_one), said(running)), (1, 1));

    let again = stopped(&rig).await;
    reopen(&again).await;
    for job_id in [stopped_one, running] {
        held(&again, job_id).await;
        looked_at(&again, job_id).await;
    }
    assert_eq!((said(stopped_one), said(running)), (2, 2));
    again.stop().await;
}

// Once a settle begun from here has looked at the torrent: one may be under
// way, and the one after it is.
async fn looked_at(service: &TorrentService, job_id: JobId) {
    let mut settles = service.inner.settled.subscribe();
    for _ in 0..2 {
        settles.mark_unchanged();
        service.inner.signal.look(job_id);
        settles.changed().await.unwrap();
    }
}

fn two_files() -> Vec<u8> {
    (0..3584_u32).map(|at| (at * 7 % 251) as u8).collect()
}

// A torrent of `two_files`, a.bin whole and b.bin ignored, held for an
// exchanged folder that has a.bin: piece 1 is a's last 512 bytes and b's first
// 512, which the side store keeps.
async fn held_with_one_aside(rig: &Rig) -> (JobId, PathBuf, PathBuf) {
    let bytes = two_files();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "side",
            &[
                ("side/a.bin", &bytes[..1536]),
                ("side/b.bin", &bytes[1536..]),
            ],
            1024,
            false,
        ))))
        .await
        .unwrap();
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Ignored)])
        .await
        .unwrap();
    fetch_pieces(&rig.service, job_id, &bytes, Some(&[0, 1]), |_| {}).await;
    super::unpacking::stored_complete(&rig.service, &rig.db, job_id).await;
    recorded(&rig.service, &rig.db, job_id).await;
    assert_eq!(store_of(&rig.service, job_id).await.side_pieces(), [1]);
    let (first, second) = met(rig, job_id, &[("side/side/a.bin", &bytes[..1536])]).await;
    (job_id, first, second)
}

async fn leveling(service: &TorrentService, job_id: JobId) -> bool {
    service.inner.live.lock().await[&job_id].leveling.is_some()
}

// A held torrent's b.bin, wanted again, still has its share in the side store
// and waits for it.
async fn waits_for_its_copy(service: &TorrentService, job_id: JobId, places: [&Path; 2]) {
    for _ in 0..3 {
        service.tick().await;
    }
    held(service, job_id).await;
    assert!(leveling(service, job_id).await);
    assert_eq!(store_of(service, job_id).await.side_pieces(), [1]);
    for dir in places {
        assert!(!dir.join("side/side/b.bin").exists());
    }
}

// The recheck lets go of it, and the copy then runs to its end.
async fn copied_after_a_recheck(
    service: &TorrentService,
    db: &Database,
    job_id: JobId,
    [first, second]: [&Path; 2],
) {
    service.recheck(job_id).await.unwrap();
    while leveling(service, job_id).await {
        service.tick().await;
    }
    assert_eq!(
        std::fs::read(second.join("side/side/b.bin")).unwrap(),
        two_files()[1536..2048]
    );
    assert!(!first.join("side/side/b.bin").exists());
    assert!(store_of(service, job_id).await.side_pieces().is_empty());
    assert_eq!(checked(service, job_id).await, 2048);
    let row = db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(row.intent(), TorrentIntent::Resumed);
    let view = service.torrent(job_id).await.unwrap();
    assert!(view.stated.is_none(), "{:?}", view.stated);
    assert_eq!(
        service.inner.live.lock().await[&job_id].levels,
        [FilePriority::Normal; 2]
    );
}

// A file wanted again while the torrent is held waits for the recheck with the
// bytes the side store keeps of it: it is no failure of the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_wanted_again_while_held_is_copied_out_after_the_recheck() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, first, second) = held_with_one_aside(&rig).await;
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Normal)])
        .await
        .unwrap();
    waits_for_its_copy(&rig.service, job_id, [&first, &second]).await;
    copied_after_a_recheck(&rig.service, &rig.db, job_id, [&first, &second]).await;
    rig.service.stop().await;
}

// A removal does not wait for a copy that waits for a recheck.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_torrent_is_removed_with_a_copy_waiting() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, first, second) = held_with_one_aside(&rig).await;
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Normal)])
        .await
        .unwrap();
    waits_for_its_copy(&rig.service, job_id, [&first, &second]).await;
    let ticking = async {
        loop {
            rig.service.tick().await;
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        removed = rig.service.remove(job_id, true) => removed.unwrap(),
        () = ticking => {}
    }
    rig.service.stop().await;
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    for dir in [&first, &second] {
        assert!(dir.join("side/side/a.bin").exists());
        assert!(!dir.join("side/side/b.bin").exists());
    }
}

// So does one wanted again and then started again while still held: the start
// neither copies its share to the folder that is there now nor lets go of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_waiting_for_the_recheck_waits_through_a_start() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, first, second) = held_with_one_aside(&rig).await;
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Normal)])
        .await
        .unwrap();
    waits_for_its_copy(&rig.service, job_id, [&first, &second]).await;

    let again = stopped(&rig).await;
    reopen(&again).await;
    waits_for_its_copy(&again, job_id, [&first, &second]).await;
    copied_after_a_recheck(&again, &rig.db, job_id, [&first, &second]).await;
    again.stop().await;
}

// Removed before the tick that records where its folder led, alone or in a
// batch, its history entry has it all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_removed_before_its_folder_is_recorded_leaves_it_in_history() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let mut jobs = Vec::new();
    for (name, seed) in [("one", 1), ("two", 2), ("three", 3)] {
        jobs.push(with_every_piece_of(&rig, name, seed).await.0);
    }
    // As each row is until the first tick after its folder is found.
    for job_id in &jobs {
        recorded(&rig.service, &rig.db, *job_id).await;
        rig.db.record_torrent_recheck(*job_id, None).unwrap();
        assert_eq!(leads(&rig.db, *job_id), None);
    }
    rig.service.remove(jobs[0], false).await.unwrap();
    let batch = [(jobs[1], false), (jobs[2], false)];
    for (_, removed) in rig.service.remove_many(&batch, true).await {
        removed.unwrap();
    }
    let found = |at: usize, name: &str| {
        rig.db
            .history_file_named(jobs[at], &format!("{name}/a.bin"))
            .unwrap()
    };
    for (at, name) in ["one", "two", "three"].into_iter().enumerate() {
        assert!(found(at, name).is_some(), "{name}");
    }
    let files: [(&str, &[u8]); 3] = [
        ("one/one/a.bin", &WHOLE),
        ("two/two/a.bin", &[2; 3000]),
        ("three/three/a.bin", &[3; 3000]),
    ];
    exchange(&rig.service, rig.dir.path(), &files).await;
    for (at, name) in ["one", "two", "three"].into_iter().enumerate() {
        assert_eq!(found(at, name), None, "{name}");
    }
    rig.service.stop().await;
}

// What history removes of a torrent is under the folder its files were written
// in: exchanged, nothing there goes, by a delete or an archive, and it is said
// once with no path. Led back, the archive takes them as it ever did.
#[tokio::test]
async fn history_removes_nothing_from_an_exchanged_folder() {
    use crate::history::delete_files::{archive_history, delete_history_rows};
    use crate::jobs::control::ArchiveHistoryOutcome;

    const LINE: &str = "a removed torrent's save folder leads elsewhere than when its files were written; they stay";
    let (lines, _guard) = crate::pipeline::graph::lines::Lines::capture_at(
        "weaver_server_torrent_store",
        tracing::Level::WARN,
    );
    let said = || {
        let said = lines.of(LINE);
        assert!(
            said.iter().all(|line| !line.contains("complete")),
            "{said:?}"
        );
        said.len()
    };
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (deleted, _) = with_every_piece_of(&rig, "one", 1).await;
    let (archived, _) = with_every_piece_of(&rig, "two", 2).await;
    for job_id in [deleted, archived] {
        recorded(&rig.service, &rig.db, job_id).await;
        rig.service.remove(job_id, false).await.unwrap();
    }
    let files: [(&str, &[u8]); 2] = [("one/one/a.bin", &WHOLE), ("two/two/a.bin", &[2; 3000])];
    let (first, second) = exchange(&rig.service, rig.dir.path(), &files).await;

    let work = Location::local(rig.dir.path().join("work"));
    let roots = [rig.service.settings().complete_root()];
    let of = |job_id| std::collections::BTreeSet::from([job_id]);
    let forget = weaver_server_composition::DuplicateIdentityOnDelete::Forget;
    let (gone, outcome) =
        delete_history_rows(&rig.db, &work, &roots, of(deleted), true, forget).await;
    outcome.unwrap();
    assert_eq!(gone, of(deleted));
    assert_eq!(said(), 1);
    let archive = || archive_history(&rig.db, &work, &roots, of(archived), 5, 50);
    let outcome = archive().await.unwrap();
    assert_eq!(
        outcome[&archived].outcome,
        ArchiveHistoryOutcome::NotManaged
    );
    assert_eq!(said(), 2);
    for dir in [&first, &second] {
        for (file, bytes) in files {
            assert_eq!(std::fs::read(dir.join(file)).unwrap(), bytes, "{file}");
        }
    }

    let complete = rig.dir.path().join("complete");
    std::fs::remove_file(&complete).unwrap();
    std::fs::rename(&first, &complete).unwrap();
    let outcome = archive().await.unwrap();
    assert_eq!(outcome[&archived].outcome, ArchiveHistoryOutcome::Archived);
    assert!(!complete.join("two/two/a.bin").exists());
    assert!(second.join("two/two/a.bin").exists());
    assert_eq!(said(), 2);
    rig.service.stop().await;
}

// A row that names no folder of its files is asked of the folder they are in,
// which for one that shared a folder is not the one it records.
#[test]
fn a_history_row_is_asked_of_the_folder_its_files_are_in() {
    let dir = tempfile::tempdir().unwrap();
    let complete = dir.path().join("complete");
    for folder in ["complete/own", "complete/flat/sub", "second/flat/sub"] {
        std::fs::create_dir_all(dir.path().join(folder)).unwrap();
    }
    let own = Location::local(complete.join("own"));
    let flat = Location::local(complete.join("flat"));
    let work = Location::local(dir.path().join("work"));
    let files = [crate::torrents::persistence::HistoryFile {
        path: flat.join("sub/a.bin").into_text(),
        whole: false,
    }];
    let led = std::fs::canonicalize(complete.join("flat")).unwrap();
    let led = led.to_str();
    let elsewhere =
        |root: Option<&Location>, led| history_leads_elsewhere(&own, root, &files, &work, led);
    assert!(!elsewhere(None, led));
    assert!(!elsewhere(Some(&flat), led));

    std::fs::rename(&complete, dir.path().join("first")).unwrap();
    // Not there is not elsewhere.
    assert!(!elsewhere(None, led));
    symlink(dir.path().join("second"), &complete).unwrap();
    assert!(elsewhere(None, led));
    assert!(elsewhere(Some(&flat), led));
    // A row from before where a folder led was kept is taken as it is.
    assert!(!elsewhere(None, None));
    assert!(!elsewhere(Some(&flat), None));
}
