// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What becomes of a cross-seed's files, and of the item it was asked for by,
// when the write that stores it is not plainly answered.

use super::*;
use crate::jobs::class::{ClassIntake, CrossSeedCame, CrossSeedMade, CrossSeedWait};
use crate::jobs::working_dir::{UNFINISHED_DIR_MARK, is_unfinished_output_dir};
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::model::QueueEvent;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::tags::TagsQueries;
use crate::torrents::snatches::{CrossSeedSnatches, SnatchDecision, SnatchKey, SnatchState};
use weaver_server_torrents::torrents::service::cross_seed::CrossSeedFailure;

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

// Not stored, it is undone, and its item is not decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_whose_write_failed_is_undone() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let key = item(&held.rig.db, 1);
    let seams = &service.inner.holds.seams;
    seams.insert_refused.store(true, Ordering::SeqCst);
    let asker = CrossSeedAsker::feed(1).for_item(key);
    let refused = asked_for(service, candidate(), asker).await.unwrap_err();
    assert!(
        matches!(refused, CrossSeedRefusal::Add(AddError::State(_))),
        "{refused:?}"
    );
    assert_eq!(decided(&held.rig.db, key), None);
    held.assert_nothing_added().await;
    service.stop().await;
}

// Not known to be stored or not, nothing of it is taken away: it may be
// there, and is after the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_that_may_be_stored_keeps_its_files() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let seams = &service.inner.holds.seams;
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    seams.insert_unread.store(true, Ordering::SeqCst);
    let refused = service.cross_seed(candidate(), Mode::default()).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused, CrossSeedRefusal::Failed(CrossSeedFailure::Unsure));
    assert_eq!(refused.wait(), Some(CrossSeedWait::Store));
    let dir = held.place().join("no-tracker").join("Other");
    assert_placed(&dir);
    assert!(is_unfinished_output_dir(&dir).unwrap());
    service.stop().await;

    let rig = &held.rig;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    let stored = rig.db.list_torrents().unwrap();
    let added = stored.iter().find(|one| one.job_id != held.source).unwrap();
    assert!(again.torrent(added.job_id).await.is_some());
    again.stop().await;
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
    assert_eq!(db.snatch_metainfo(key).unwrap(), None);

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

// Not there though its commit was never answered, it never will be: it is
// undone, and is added when it is asked for again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_whose_commit_was_lost_is_undone() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let seams = &service.inner.holds.seams;
    seams.insert_undone.store(true, Ordering::SeqCst);
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    let refused = held.refused(candidate(), HARD_LINKS).await;
    assert!(
        matches!(refused, CrossSeedRefusal::Add(AddError::State(_))),
        "{refused:?}"
    );
    held.assert_nothing_added().await;

    let dir = held.place().join("no-tracker").join("Other");
    let added = service.cross_seed(candidate(), Mode::default());
    let added = added.await.unwrap();
    let view = service.torrent(added.job_id).await.unwrap();
    assert_eq!(view.storage_dir.map(PathBuf::from), Some(dir.clone()));
    assert_placed(&dir);
    assert!(!is_unfinished_output_dir(&dir).unwrap());
    service.stop().await;
}

// Stored by an add that could not tell, it is brought to join the others as
// soon as it is found: asked for again it is here already, and is shown, and
// its item has the torrent made for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_found_stored_is_shown_without_a_restart() {
    let held = Held::new().await;
    let (service, db) = (&held.rig.service, &held.rig.db);
    let key = item(db, 1);
    let asker = CrossSeedAsker::feed(1).for_item(key);
    let seams = &service.inner.holds.seams;
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    seams.insert_unread.store(true, Ordering::SeqCst);
    let refused = asked_for(service, candidate(), asker).await.unwrap_err();
    assert_eq!(refused, CrossSeedRefusal::Failed(CrossSeedFailure::Unsure));
    let queue = queue();
    let mut changes = queue.state().subscribe_job_changes();
    service.publish_to(queue);

    let CrossSeedRefusal::AlreadyHeld(job_id) = held.refused(candidate(), HARD_LINKS).await else {
        panic!("it was stored");
    };
    assert_ne!(job_id, held.source);
    assert!(service.torrent(job_id).await.is_some());
    let view = seeding_view(service, &mut changes, job_id).await;
    let dir = PathBuf::from(view.storage_dir.unwrap());
    assert_placed(&dir);
    assert!(!dir.join(UNFINISHED_DIR_MARK).exists());
    let class = service.class();
    let intake: &dyn ClassIntake = class.intake().unwrap();
    let asked = intake.cross_seed(candidate(), asker, Reached::default());
    let made = CrossSeedMade {
        job_id,
        decision: SnatchDecision::Added,
    };
    assert_eq!(asked.await.unwrap().came, CrossSeedCame::Made(made));
    service.stop().await;
}

// What became of every add is known: there is none to look for.
fn settled(service: &TorrentService) -> bool {
    service.settled_unsure().is_none()
}

// Nobody asks for it again: the tick finds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_stored_unknown_to_its_add_is_brought_by_a_tick() {
    let held = Held::new().await;
    let (service, db) = (&held.rig.service, &held.rig.db);
    assert!(settled(service));
    let key = item(db, 1);
    let asker = CrossSeedAsker::feed(1).for_item(key);
    let seams = &service.inner.holds.seams;
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    seams.insert_unread.store(true, Ordering::SeqCst);
    let refused = asked_for(service, candidate(), asker).await.unwrap_err();
    assert_eq!(refused, CrossSeedRefusal::Failed(CrossSeedFailure::Unsure));
    let (job_id, _) = db.snatch_made(key).unwrap().unwrap();
    assert!(service.torrent(job_id).await.is_none());

    // Not read, it is as it was.
    seams.insert_unread.store(true, Ordering::SeqCst);
    service.settled_unsure().unwrap().await;
    assert!(!seams.insert_unread.load(Ordering::SeqCst));
    assert!(service.torrent(job_id).await.is_none());
    assert!(!settled(service));

    let queue = queue();
    let mut changes = queue.state().subscribe_job_changes();
    service.publish_to(queue);
    service.tick().await;
    while service.torrent(job_id).await.is_none() {
        changes.changed().await.unwrap();
    }
    let view = seeding_view(service, &mut changes, job_id).await;
    let dir = PathBuf::from(view.storage_dir.unwrap());
    assert_placed(&dir);
    assert!(!dir.join(UNFINISHED_DIR_MARK).exists());
    assert!(settled(service));
    service.stop().await;
}

// Never stored, what was placed for it is taken away once that is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_never_stored_unknown_to_its_add_is_undone_by_a_look() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let seams = &service.inner.holds.seams;
    let dir = held.place().join("no-tracker").join("Other");
    let unsure = async || {
        seams.insert_undone.store(true, Ordering::SeqCst);
        seams.insert_ack_lost.store(true, Ordering::SeqCst);
        seams.insert_unread.store(true, Ordering::SeqCst);
        let refused = held.refused(candidate(), HARD_LINKS).await;
        assert_eq!(refused, CrossSeedRefusal::Failed(CrossSeedFailure::Unsure));
        assert_placed(&dir);
        assert!(!settled(service));
    };
    unsure().await;
    let look = service.settled_unsure().unwrap();
    // One look at a time.
    assert!(service.settled_unsure().is_none());
    look.await;
    assert!(!dir.exists());
    assert!(settled(service));
    held.assert_held_whole();

    // Placed there since by another, it is that one's.
    unsure().await;
    let added = service.cross_seed(candidate(), Mode::default()).await;
    let added = added.unwrap();
    service.settled_unsure().unwrap().await;
    assert!(settled(service));
    assert_placed(&dir);
    let view = service.torrent(added.job_id).await.unwrap();
    assert_eq!(view.storage_dir.map(PathBuf::from), Some(dir));
    service.stop().await;
}

// An ordinary torrent, the same: what was made for it goes only when it is
// known not to be stored, and found stored it is shown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrents_folder_goes_only_when_it_is_known_not_to_be_stored() {
    let rig = rig(set_clock());
    let service = &rig.service;
    service.open().await.unwrap();
    let seams = &service.inner.holds.seams;
    let folder = |job_id: JobId| {
        // The folder that has the job's marker, wherever it was made.
        let mut folders = vec![rig.dir.path().to_path_buf()];
        while let Some(dir) = folders.pop() {
            if crate::jobs::working_dir::output_dir_owner(&dir)
                == Some(crate::jobs::working_dir::OutputDirOwner::Job(job_id))
            {
                return Some(dir);
            }
            for entry in std::fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    folders.push(entry.path());
                }
            }
        }
        None
    };
    let [a, _] = content();
    let one = metainfo("one", &[("one.bin", &a), ("two.bin", &a)], PIECE, false);
    let add = || service.add(request(AddSource::Metainfo(one.clone())));

    seams.insert_refused.store(true, Ordering::SeqCst);
    assert!(matches!(add().await, Err(AddError::State(_))));
    let last = rig.db.reserve_next_job_id().unwrap().0;
    assert_eq!(folder(JobId(last - 1)), None);

    // Its commit was never answered, and it is not there.
    seams.insert_undone.store(true, Ordering::SeqCst);
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    assert!(matches!(add().await, Err(AddError::State(_))));
    assert_eq!(folder(JobId(last + 1)), None);

    // It is there, and could not be read.
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    seams.insert_unread.store(true, Ordering::SeqCst);
    assert!(matches!(add().await, Err(AddError::State(_))));
    let stored = JobId(last + 2);
    assert!(folder(stored).is_some());
    assert!(service.torrent(stored).await.is_none());
    assert!(matches!(add().await, Err(AddError::Duplicate(found)) if found == stored));
    assert!(service.torrent(stored).await.is_some());
    assert!(settled(service));

    // What was made for a magnet goes by the same rule.
    let mut settings = service.settings();
    settings.torrent.incomplete_dir = Some(rig.dir.path().join("incomplete"));
    service.set_settings(settings).await;
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr=http://127.0.0.1:9/announce",
        "ab".repeat(20)
    );
    let mut last = stored;
    for (read, stays) in [(true, false), (false, true)] {
        seams.insert_undone.store(true, Ordering::SeqCst);
        seams.insert_unread.store(!read, Ordering::SeqCst);
        seams.insert_ack_lost.store(true, Ordering::SeqCst);
        let added = service.add(request(AddSource::Magnet(magnet.clone())));
        assert!(matches!(added.await, Err(AddError::State(_))));
        last = JobId(rig.db.reserve_next_job_id().unwrap().0 - 1);
        assert_eq!(folder(last).is_some(), stays);
        assert_eq!(settled(service), !stays);
    }
    service.settled_unsure().unwrap().await;
    assert!(settled(service));
    assert_eq!(folder(last), None);
    service.stop().await;
}

// How many jobs the queue said were created, each of `of`.
fn creations(
    events: &mut tokio::sync::broadcast::Receiver<weaver_server_base::events::model::PipelineEvent>,
    of: &[JobId],
) -> usize {
    use weaver_server_base::events::model::PipelineEvent;
    let mut created = 0;
    while let Ok(event) = events.try_recv() {
        if let PipelineEvent::JobCreated { job_id, .. } = event {
            assert!(of.contains(&job_id));
            created += 1;
        }
    }
    created
}

// Found stored, each is as its add would have left it: with its tags, and
// without the files left out, said to be added, once, however many a look
// finds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn torrents_found_stored_are_as_their_adds_would_have_left_them() {
    let rig = rig(set_clock());
    let service = &rig.service;
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    service.open().await.unwrap();
    rig.db
        .save_post_processing_settings(&PostProcessingSettings {
            execution_enabled: true,
            unacceptable_extensions: vec!["nfo".into()],
            ..PostProcessingSettings::default()
        })
        .unwrap();
    let queue = queue();
    service.publish_to(queue.clone());
    let seams = &service.inner.holds.seams;
    let next = || JobId(rig.db.reserve_next_job_id().unwrap().0 + 1);
    let unsure = async |stored: bool, source| {
        let job_id = next();
        seams.insert_undone.store(!stored, Ordering::SeqCst);
        seams.insert_ack_lost.store(true, Ordering::SeqCst);
        seams.insert_unread.store(true, Ordering::SeqCst);
        let request = AddRequest {
            tags: vec!["kept".to_owned()],
            ..request(source)
        };
        assert!(matches!(
            service.add(request).await,
            Err(AddError::State(_))
        ));
        assert!(rig.db.job_tags(job_id).unwrap().is_empty());
        job_id
    };
    let files: [(&str, &[u8]); 2] = [("a.bin", &[1; 128]), ("b.nfo", &[2; 64])];
    let of = |name: &str| AddSource::Metainfo(metainfo(name, &files, 64, false));
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr=http://127.0.0.1:9/announce",
        "ab".repeat(20)
    );
    let found = [
        unsure(true, of("one")).await,
        unsure(true, of("two")).await,
        unsure(true, of("three")).await,
        unsure(true, AddSource::Magnet(magnet)).await,
    ];
    let never = [
        unsure(false, of("four")).await,
        unsure(false, of("five")).await,
    ];
    let added = |job_id: JobId| {
        let events = rig.db.queued_script_events(QueueEvent::TorrentAdded);
        events
            .iter()
            .filter(|event| event.job_id == Some(job_id.0))
            .count()
    };
    let counted = || service.inner.counters.count(TorrentEvent::Added);
    assert_eq!(counted(), 0);

    let mut events = queue.subscribe_events();
    service.settled_unsure().unwrap().await;
    assert!(settled(service));
    assert_eq!(creations(&mut events, &found), found.len());

    rig.db.admitted_so_far().await;
    assert_eq!(counted(), found.len() as u64);
    for job_id in found {
        assert_eq!(added(job_id), 1);
        assert_eq!(rig.db.job_tags(job_id).unwrap(), ["kept"]);
        assert_eq!(service.torrent(job_id).await.unwrap().tags, ["kept"]);
        assert!(queue.get_job(job_id).is_ok());
    }
    for job_id in &found[..3] {
        let levels = [FilePriority::Normal, FilePriority::Ignored];
        assert_eq!(rig.db.torrent_file_priorities(*job_id).unwrap(), levels);
        assert_eq!(service.torrent(*job_id).await.unwrap().wanted_bytes, 128);
    }
    for job_id in never {
        assert_eq!(added(job_id), 0);
        assert!(service.torrent(job_id).await.is_none());
        assert!(rig.db.job_tags(job_id).unwrap().is_empty());
    }

    // Asked for again, or looked for, none is said to be added again.
    let again = service.add(request(of("one"))).await;
    assert!(matches!(again, Err(AddError::Duplicate(job_id)) if job_id == found[0]));
    service.tick().await;
    rig.db.admitted_so_far().await;
    assert_eq!((added(found[0]), counted()), (1, found.len() as u64));
    service.stop().await;
}

// A cross-seed, the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_found_stored_is_said_to_be_added_once() {
    let held = Held::new().await;
    let (service, db) = (&held.rig.service, &held.rig.db);
    db.enable_queue_scripts_for_test(held.rig.dir.path());
    let seams = &service.inner.holds.seams;
    seams.insert_ack_lost.store(true, Ordering::SeqCst);
    seams.insert_unread.store(true, Ordering::SeqCst);
    let refused = held.refused(candidate(), HARD_LINKS).await;
    assert_eq!(refused, CrossSeedRefusal::Failed(CrossSeedFailure::Unsure));
    let counted = service.inner.counters.count(TorrentEvent::Added);
    let queue = queue();
    let mut events = queue.subscribe_events();
    service.publish_to(queue);
    let CrossSeedRefusal::AlreadyHeld(job_id) = held.refused(candidate(), HARD_LINKS).await else {
        panic!("it was stored");
    };
    held.refused(candidate(), HARD_LINKS).await;
    db.admitted_so_far().await;
    let added = db.queued_script_events(QueueEvent::TorrentAdded);
    assert_eq!(added.len(), 1);
    assert_eq!(added[0].job_id, Some(job_id.0));
    assert_eq!(
        service.inner.counters.count(TorrentEvent::Added),
        counted + 1
    );
    assert_eq!(creations(&mut events, &[job_id]), 1);
    service.stop().await;
}

// Makes hard links, once it is let.
struct Gate {
    began: tokio::sync::mpsc::UnboundedSender<()>,
    go: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Links for Gate {
    fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked> {
        HARD_LINKS.clone_file(source, to)
    }

    fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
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
    assert!(!is_unfinished_output_dir(&dir).unwrap());
    // As a process that died right after the torrent was stored leaves it.
    std::fs::write(dir.join(UNFINISHED_DIR_MARK), b"").unwrap();
    held.rig.service.remove(added.job_id, false).await.unwrap();
    assert_placed(&dir);
    assert!(!is_unfinished_output_dir(&dir).unwrap());

    std::fs::write(dir.join(UNFINISHED_DIR_MARK), b"").unwrap();
    let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
        &held.rig.db,
        held.rig.dir.path(),
        &[],
        std::collections::BTreeSet::from([added.job_id]),
        false,
        weaver_server_composition::DuplicateIdentityOnDelete::Forget,
    )
    .await;
    outcome.unwrap();
    assert!(deleted.contains(&added.job_id));
    assert_placed(&dir);
    assert!(!is_unfinished_output_dir(&dir).unwrap());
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
    let finished = tokio::task::spawn_blocking(move || finish_retiring(&db, &work));
    assert_eq!(finished.await.unwrap().unwrap().len(), 1);
    assert_placed(&dir);
    assert!(!is_unfinished_output_dir(&dir).unwrap());
}
