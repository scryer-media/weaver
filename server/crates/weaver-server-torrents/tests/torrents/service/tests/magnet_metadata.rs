// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A magnet's metadata step: its writes hold no lock the other torrents
// wait on, and an edit of the magnet made meanwhile lands after its
// metadata, kept.

use super::completion::hold_graph_checkpoint;
use super::*;
use crate::persistence::checkpoint_write::CheckpointControl;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::queries::TorrentsQueries;
use std::net::IpAddr;
use std::sync::atomic::Ordering;

const LINKED: &str = "http://y.invalid/announce";
const EDITED: &str = "http://x.invalid/announce";
const SEED: &str = "http://w.invalid/seed/";

// A paused magnet of the hash of `bytes`, its link naming one tracker.
async fn paused_magnet(rig: &Rig, bytes: &[u8]) -> JobId {
    let v1 = parse(bytes).unwrap().hashes.v1.unwrap().0;
    let hash: String = v1.iter().map(|byte| format!("{byte:02x}")).collect();
    rig.service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!(
                "magnet:?xt=urn:btih:{hash}&tr=http%3A%2F%2Fy.invalid%2Fannounce"
            )))
        })
        .await
        .unwrap()
}

// Refuse just the network mark, after the tracker rows have been replaced.
// Neither a single edit, a batch, nor a metadata save may commit without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_i2p_mark_rolls_back_tracker_edits_and_magnet_metadata() {
    use crate::persistence::sql_runtime::SqlRuntime;

    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let hidden = "http://tracker.i2p/announce";
    let bytes = announcing(&plain("magnet", 7), hidden);
    let magnet = paused_magnet(&rig, &bytes).await;
    let attached = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("attached", 8)))
        })
        .await
        .unwrap();
    let listed = rig.db.list_torrent_trackers(magnet).unwrap();
    let datastore = rig.db.datastore();
    rig.db
        .run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "CREATE TRIGGER refuse_i2p BEFORE UPDATE OF i2p ON torrents \
             WHEN NEW.i2p = TRUE BEGIN SELECT RAISE(ABORT, 'refused'); END",
                &[],
            )
            .await?;
            Ok(())
        })
        .unwrap();
    let added = vec![vec![hidden.to_owned()]];
    assert!(matches!(
        rig.service.add_trackers(magnet, added.clone()).await,
        Err(ActionError::State(_))
    ));
    assert_eq!(rig.db.list_torrent_trackers(magnet).unwrap(), listed);
    let outcome = rig
        .service
        .add_trackers_many(&[attached, magnet], &added)
        .await;
    for id in [attached, magnet] {
        assert!(matches!(outcome.get(&id), Some(Err(ActionError::State(_)))));
        assert!(!rig.db.get_torrent(id).unwrap().unwrap().i2p);
    }
    assert!(rig.db.list_torrent_trackers(attached).unwrap().is_empty());
    assert_eq!(rig.db.list_torrent_trackers(magnet).unwrap(), listed);
    assert!(!handle_of(&rig.service, attached).await.is_i2p());
    {
        let live = rig.service.inner.live.lock().await;
        assert_eq!(live[&magnet].trackers.as_ref(), listed.as_slice());
        assert!(live[&attached].trackers.is_empty());
    }
    assert!(matches!(
        rig.service
            .resolved(magnet, Bytes::from(bytes), &[], Default::default())
            .await,
        Err(AddError::State(_))
    ));
    let row = rig.db.get_torrent(magnet).unwrap().unwrap();
    assert!(row.metainfo.is_none() && !row.i2p);
    assert_eq!(rig.db.list_torrent_trackers(magnet).unwrap(), listed);
    rig.service.stop().await;
}

// A lost acknowledgement follows the actual SQL commit. Only a mark that
// changed in that transaction can confirm the entire batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_tracker_commit_uses_only_a_new_i2p_mark_as_proof() {
    let rig = rig(set_clock());
    let service = &rig.service;
    service.open().await.unwrap();
    let magnet = paused_magnet(&rig, &plain("magnet", 7)).await;
    let attached = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("attached", 8)))
        })
        .await
        .unwrap();
    assert!(!handle_of(service, attached).await.is_i2p());
    let hidden = "http://tracker.i2p/announce";
    let lost = &service.inner.holds.seams.tracker_ack_lost;
    lost.store(true, Ordering::SeqCst);
    let saved = service
        .add_trackers_many(&[attached, magnet], &[vec![hidden.into()]])
        .await;
    assert!(saved[&attached].is_ok() && saved[&magnet].is_ok());
    assert!(handle_of(service, attached).await.is_i2p());
    assert!(service.inner.live.lock().await[&magnet].record.i2p);

    // Both bits were already set. Even a successful reread of either bit
    // cannot say whether these removals committed. Keep both torrents off.
    lost.store(true, Ordering::SeqCst);
    let unresolved = service
        .remove_trackers_many(&[attached, magnet], &[hidden.into()])
        .await;
    service.follow_routes().await;
    service.resume(magnet).await.unwrap();
    {
        let live = service.inner.live.lock().await;
        for id in [attached, magnet] {
            assert!(matches!(
                unresolved.get(&id),
                Some(Err(ActionError::State(_)))
            ));
            assert!(live[&id].restore_held.is_some());
            assert!(live[&id].attached.is_none() && live[&id].fetching.is_none());
        }
    }
    assert!(
        service
            .add_trackers(magnet, vec![vec![EDITED.into()]])
            .await
            .is_err()
    );
    service.stop().await;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert!(handle_of(&again, attached).await.is_i2p());
    assert!(again.inner.live.lock().await[&attached].trackers.is_empty());
    again.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_i2p_magnet_with_only_an_ip_tracker_waits_without_announcing() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let magnet = paused_magnet(&rig, &plain("magnet", 7)).await;
    let hidden = "http://tracker.i2p/announce";
    rig.service
        .add_trackers(magnet, vec![vec![hidden.into()]])
        .await
        .unwrap();
    rig.service
        .remove_trackers(magnet, &[hidden.into()])
        .await
        .unwrap();
    assert!(rig.db.get_torrent(magnet).unwrap().unwrap().i2p);
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    let mut published = again.inner.published.subscribe();
    again.resume(magnet).await.unwrap();
    published
        .wait_for(|state| {
            state
                .job(magnet)
                .is_some_and(|job| job.torrent.fetch.is_some())
        })
        .await
        .unwrap();
    {
        let live = again.inner.live.lock().await;
        let torrent = &live[&magnet];
        assert_eq!(torrent.trackers.len(), 1);
        assert_eq!(torrent.trackers[0].url, LINKED);
        let fetch = torrent.fetching.as_ref().unwrap();
        assert_eq!(*fetch.phase.borrow(), weaver_torrent::FetchPhase::Waiting);
        assert!(
            fetch
                .trackers
                .as_ref()
                .is_none_or(|table| table.announces().is_empty())
        );
    }
    again.stop().await;
}

// A magnet's metadata step under way, its metainfo write held on its
// job's lane: the step's task, and the hold's control and end.
struct HeldStep {
    resolving: tokio::task::JoinHandle<Result<(), AddError>>,
    control: CheckpointControl,
    ended: tokio::sync::oneshot::Receiver<Result<(), Arc<crate::StateError>>>,
}

impl HeldStep {
    // The write goes on, the step ends, and how it ended.
    async fn release(self) -> Result<(), AddError> {
        self.control.cancel();
        assert!(self.ended.await.unwrap().is_err());
        self.resolving.await.unwrap()
    }
}

// The metadata step of `job_id` on `bytes`, begun once its job's lane is
// held, and returned once it holds its claim.
async fn held_step(rig: &Rig, job_id: JobId, bytes: Vec<u8>) -> HeldStep {
    let db = rig.db.clone();
    let (control, ended) = tokio::task::spawn_blocking(move || hold_graph_checkpoint(&db, job_id))
        .await
        .unwrap();
    let (claimed, at_claim) = tokio::sync::oneshot::channel();
    let (go_on, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.claimed.set(claimed, released);
    let resolving = tokio::spawn({
        let service = rig.service.clone();
        async move {
            service
                .resolved(job_id, Bytes::from(bytes), &[], Default::default())
                .await
        }
    });
    at_claim.await.unwrap();
    go_on.send(()).unwrap();
    HeldStep {
        resolving,
        control,
        ended,
    }
}

// Until `count` edits in all began to wait for a metadata step.
pub(super) async fn edits_waiting(service: &TorrentService, count: usize) {
    let seams = &service.inner.holds.seams;
    loop {
        let rung = seams.edit_waited.notified();
        tokio::pin!(rung);
        rung.as_mut().enable();
        if seams.edit_waits.load(Ordering::SeqCst) >= count {
            return;
        }
        rung.await;
    }
}

pub(super) fn waits_so_far(service: &TorrentService) -> usize {
    service.inner.holds.seams.edit_waits.load(Ordering::SeqCst)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_an_i2p_tracker_edit_only_stops_it_before_admission() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = announcing(&plain("magnet", 7), LINKED);
    let job_id = paused_magnet(&rig, &bytes).await;
    let step = held_step(&rig, job_id, bytes).await;
    let waits = waits_so_far(&rig.service);
    let waiting = tokio::spawn({
        let service = rig.service.clone();
        async move {
            service
                .add_trackers(job_id, vec![vec!["http://cancelled.i2p/announce".into()]])
                .await
        }
    });
    edits_waiting(&rig.service, waits + 1).await;
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    step.release().await.unwrap();
    assert!(!handle_of(&rig.service, job_id).await.is_i2p());
    assert!(!rig.db.get_torrent(job_id).unwrap().unwrap().i2p);

    let hidden = "http://committed.i2p/announce";
    let (reached, committed) = tokio::sync::oneshot::channel();
    let (resume, release) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.tracker_commit.set(reached, release);
    let admitted = tokio::spawn({
        let service = rig.service.clone();
        async move {
            service
                .add_trackers_many(&[job_id], &[vec![hidden.into()]])
                .await
        }
    });
    committed.await.unwrap();
    assert!(rig.db.get_torrent(job_id).unwrap().unwrap().i2p);
    admitted.abort();
    assert!(admitted.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    // The task owns the list until the handoff. A read after it must see
    // exactly the committed trackers, including in the engine.
    let live = rig.service.inner.live.lock().await;
    let torrent = &live[&job_id];
    assert!(torrent.record.i2p);
    assert!(torrent.attached.as_ref().unwrap().handle.is_i2p());
    let urls: Vec<_> = torrent
        .trackers
        .iter()
        .map(|tracker| tracker.url.as_str())
        .collect();
    assert_eq!(urls, [LINKED, hidden]);
    drop(live);
    rig.service.stop().await;
}

// The four edits of `job_id`: a tracker added, a peer banned, a web seed
// added and its first file set to `level`.
async fn four_edits(
    service: &TorrentService,
    job_id: JobId,
    ip: IpAddr,
    level: FilePriority,
) -> Vec<Result<(), ActionError>> {
    vec![
        service
            .add_trackers(job_id, vec![vec![EDITED.to_owned()]])
            .await,
        service.ban_peers(job_id, &[ip]).await,
        service.add_web_seeds(job_id, vec![SEED.to_owned()]).await,
        service.set_file_priorities(job_id, &[(0, level)]).await,
    ]
}

// The four edits as they stand on `job_id`, in memory and in its rows.
async fn four_edits_kept(rig: &Rig, job_id: JobId, ip: IpAddr, level: FilePriority) {
    let ban = weaver_torrent::Ban::Operator(ip);
    {
        let live = rig.service.inner.live.lock().await;
        let torrent = &live[&job_id];
        assert!(torrent.trackers.iter().any(|tracker| tracker.url == EDITED));
        assert!(torrent.banned().contains(&ban));
        assert_eq!(torrent.levels.first(), Some(&level));
    }
    assert!(
        rig.db
            .list_torrent_trackers(job_id)
            .unwrap()
            .iter()
            .any(|tracker| tracker.url == EDITED)
    );
    assert!(rig.db.torrent_peers(job_id).unwrap().banned.contains(&ban));
    assert_eq!(
        rig.db.torrent_file_priorities(job_id).unwrap().first(),
        Some(&level)
    );
    assert_eq!(
        rig.service.web_seeds_of(&[job_id]).await.get(&job_id),
        Some(&vec![SEED.to_owned()])
    );
    let stored = rig
        .db
        .get_torrent(job_id)
        .unwrap()
        .unwrap()
        .metainfo
        .unwrap();
    assert!(stored.windows(SEED.len()).any(|at| at == SEED.as_bytes()));
}

// While one magnet's metainfo write is held, the other torrents go on: a
// tick and a settle turn end, another torrent's checkpoint lands, and its
// edits return. The magnet reads in its view, its list row and the
// snapshot as it did before its metadata came. Once the write lands, the
// metadata is the magnet's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnets_held_metadata_write_holds_up_no_other_torrent() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let other_bytes = vec![0x3c_u8; 3000];
    let other = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(metainfo(
                "other",
                &[("other/a.bin", &other_bytes)],
                1024,
                false,
            )))
        })
        .await
        .unwrap();
    let bytes = announcing(&plain("magnet", 7), LINKED);
    let magnet = paused_magnet(&rig, &bytes).await;
    rig.service.publish().await;
    let view = rig.service.torrent(magnet).await.unwrap();
    let listed_of =
        |listed: Vec<TorrentView>| listed.into_iter().find(|view| view.job_id == magnet);
    let listed = listed_of(rig.service.torrents(None).await);
    assert!(listed.is_some());
    let row = rig.service.snapshot().row(magnet).unwrap();

    let step = held_step(&rig, magnet, bytes).await;
    rig.service.tick().await;
    let mut settled = rig.service.inner.settled.subscribe();
    let turn = *settled.borrow_and_update();
    rig.service.inner.signal.look(other);
    settled.wait_for(|now| *now > turn).await.unwrap();
    let (intake, layout) = {
        let live = rig.service.inner.live.lock().await;
        let torrent = &live[&other];
        (
            torrent.intake.clone().unwrap(),
            torrent.layout.clone().unwrap(),
        )
    };
    let range = layout.piece_range(0);
    intake
        .verified(
            0,
            &Bytes::copy_from_slice(&other_bytes[range.start as usize..range.end as usize]),
        )
        .unwrap();
    rig.service.save_checkpoints([other, magnet].into()).await;
    assert_eq!(kept_pieces(&rig.db, other), 1);
    let ip: IpAddr = "192.0.2.7".parse().unwrap();
    let waits = waits_so_far(&rig.service);
    // A level that leaves it short of complete, so the queue is as it was.
    for edit in four_edits(&rig.service, other, ip, FilePriority::High).await {
        edit.unwrap();
    }
    assert_eq!(waits_so_far(&rig.service), waits);
    four_edits_kept(&rig, other, ip, FilePriority::High).await;
    rig.service.publish().await;
    assert_eq!(rig.service.torrent(magnet).await.unwrap(), view);
    assert_eq!(listed_of(rig.service.torrents(None).await), listed);
    assert_eq!(rig.service.snapshot().row(magnet).unwrap(), row);
    assert!(
        rig.db
            .get_torrent(magnet)
            .unwrap()
            .unwrap()
            .metainfo
            .is_none()
    );

    step.release().await.unwrap();
    let live = rig.service.inner.live.lock().await;
    let torrent = &live[&magnet];
    assert!(torrent.record.metainfo.is_some());
    assert!(torrent.layout.is_some());
    assert!(!torrent.in_unlocked_step());
    drop(live);
    rig.service.stop().await;
}

// A tracker edit, a ban, a web seed edit and a file level edit of a magnet
// made while its metainfo write is held each return once its metadata
// landed, and each is kept, in memory and in its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn edits_of_a_magnet_during_its_metadata_land_after_it_and_are_kept() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = announcing(&plain("magnet", 7), LINKED);
    let magnet = paused_magnet(&rig, &bytes).await;
    let step = held_step(&rig, magnet, bytes).await;
    let ip: IpAddr = "192.0.2.9".parse().unwrap();
    let waits = waits_so_far(&rig.service);
    let edits: Vec<_> = (0..4)
        .map(|edit| {
            let service = rig.service.clone();
            tokio::spawn(async move {
                let made = match edit {
                    0 => {
                        service
                            .add_trackers(magnet, vec![vec![EDITED.to_owned()]])
                            .await
                    }
                    1 => service.ban_peers(magnet, &[ip]).await,
                    2 => service.add_web_seeds(magnet, vec![SEED.to_owned()]).await,
                    _ => {
                        service
                            .set_file_priorities(magnet, &[(0, FilePriority::Ignored)])
                            .await
                    }
                };
                // Returned with the metadata in place.
                let metainfo = service.inner.live.lock().await[&magnet]
                    .record
                    .metainfo
                    .is_some();
                (made, metainfo)
            })
        })
        .collect();
    edits_waiting(&rig.service, waits + 4).await;
    assert!(edits.iter().all(|edit| !edit.is_finished()));

    step.release().await.unwrap();
    for edit in edits {
        let (made, metainfo) = edit.await.unwrap();
        made.unwrap();
        assert!(metainfo);
    }
    four_edits_kept(&rig, magnet, ip, FilePriority::Ignored).await;
    // The link's tracker and the metainfo's stay beside the edit.
    let urls: Vec<String> = rig
        .db
        .list_torrent_trackers(magnet)
        .unwrap()
        .into_iter()
        .map(|tracker| tracker.url)
        .collect();
    assert!(urls.iter().any(|url| url == LINKED), "{urls:?}");
    rig.service.stop().await;
}

// A removal of a magnet made while its metainfo write is held waits for
// its metadata and then removes it, as when it waited for the lock the
// step held throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_removed_during_its_metadata_is_removed_after_it() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = announcing(&plain("magnet", 7), LINKED);
    let magnet = paused_magnet(&rig, &bytes).await;
    let step = held_step(&rig, magnet, bytes).await;
    let waits = waits_so_far(&rig.service);
    let removing = tokio::spawn({
        let service = rig.service.clone();
        async move { service.remove(magnet, true).await }
    });
    edits_waiting(&rig.service, waits + 1).await;
    assert!(!removing.is_finished());
    step.release().await.unwrap();
    removing.await.unwrap().unwrap();
    assert!(rig.service.torrent(magnet).await.is_none());
    assert!(rig.db.get_torrent(magnet).unwrap().is_none());
    rig.service.stop().await;
}

// The step's task ended while its write is held lets go of its claim: an
// edit waiting for it goes on, and the next one does not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnets_metadata_step_cancelled_lets_its_waiting_edit_go_on() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = announcing(&plain("magnet", 7), LINKED);
    let magnet = paused_magnet(&rig, &bytes).await;
    let step = held_step(&rig, magnet, bytes).await;
    let waits = waits_so_far(&rig.service);
    let editing = tokio::spawn({
        let service = rig.service.clone();
        async move {
            service
                .add_trackers(magnet, vec![vec![EDITED.to_owned()]])
                .await
        }
    });
    edits_waiting(&rig.service, waits + 1).await;
    step.resolving.abort();
    assert!(step.resolving.await.unwrap_err().is_cancelled());
    editing.await.unwrap().unwrap();
    rig.service
        .ban_peers(magnet, &["192.0.2.3".parse().unwrap()])
        .await
        .unwrap();
    assert_eq!(waits_so_far(&rig.service), waits + 1);
    assert!(!rig.service.inner.live.lock().await[&magnet].in_unlocked_step());
    step.control.cancel();
    assert!(step.ended.await.unwrap().is_err());
    rig.service.stop().await;
}

// The metainfo write refused lets go of the claim: the step fails as
// before, what it set before its write is set, and an edit waiting for it
// goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnets_failed_metadata_write_lets_its_waiting_edit_go_on() {
    use crate::persistence::sql_runtime::SqlRuntime;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = announcing(&plain("magnet", 7), LINKED);
    let magnet = paused_magnet(&rig, &bytes).await;
    let refuse = format!(
        "CREATE TRIGGER refuse_metainfo_{job} BEFORE INSERT ON torrent_metainfo \
         WHEN NEW.job_id = {job} BEGIN SELECT RAISE(FAIL, 'refused'); END",
        job = magnet.0
    );
    let datastore = rig.db.datastore();
    rig.db
        .run_sql_blocking(async move {
            SqlRuntime::execute(datastore.write_exec(), &refuse, &[]).await?;
            Ok(())
        })
        .unwrap();
    let step = held_step(&rig, magnet, bytes).await;
    let waits = waits_so_far(&rig.service);
    let editing = tokio::spawn({
        let service = rig.service.clone();
        async move {
            service
                .add_trackers(magnet, vec![vec![EDITED.to_owned()]])
                .await
        }
    });
    edits_waiting(&rig.service, waits + 1).await;
    assert!(step.release().await.is_err());
    editing.await.unwrap().unwrap();
    let live = rig.service.inner.live.lock().await;
    let torrent = &live[&magnet];
    assert!(!torrent.in_unlocked_step());
    assert_eq!(torrent.record.name, "magnet");
    assert!(torrent.record.metainfo.is_some());
    assert!(torrent.layout.is_none());
    assert!(torrent.trackers.iter().any(|tracker| tracker.url == EDITED));
    drop(live);
    rig.service.stop().await;
}

// A magnet's metadata with nothing held and no edit: its row, trackers,
// file levels, peers, view and list row, and what the service wrote, as
// one text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnets_metadata_lands_whole() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = announcing(&plain("magnet", 7), LINKED);
    let magnet = paused_magnet(&rig, &bytes).await;
    rig.service
        .resolved(magnet, Bytes::from(bytes.clone()), &[], Default::default())
        .await
        .unwrap();
    rig.service.publish().await;
    let row = rig.db.get_torrent(magnet).unwrap().unwrap();
    assert_eq!(row.metainfo.as_deref(), Some(&bytes[..]));
    assert_eq!(row.name, "magnet");
    assert_eq!(
        row.storage_dir.as_deref(),
        Some(
            &*rig
                .dir
                .path()
                .join("complete")
                .join("magnet")
                .to_string_lossy()
        )
    );
    assert_eq!(
        rig.db.torrent_file_priorities(magnet).unwrap(),
        Vec::<FilePriority>::new()
    );
    assert_eq!(
        rig.db.torrent_peers(magnet).unwrap(),
        ResumePeers::default()
    );
    let urls: Vec<String> = rig
        .db
        .list_torrent_trackers(magnet)
        .unwrap()
        .into_iter()
        .map(|tracker| tracker.url)
        .collect();
    assert_eq!(urls, [LINKED]);
    let view = rig.service.torrent(magnet).await.unwrap();
    assert_eq!(view.name, "magnet");
    assert_eq!(view.total_bytes, 3000);
    assert_eq!(view.queue_position, Some(1));
    let listed = rig.service.snapshot().row(magnet).unwrap();
    assert_eq!(listed.view.name, view.name);
    assert_eq!(listed.view.total_bytes, view.total_bytes);
    assert_eq!(listed.trackers.count, 1);
    rig.service.stop().await;
}

// Tracker rules reloaded while a magnet's metadata step runs, after its
// trackers are written and before what it made is set: the magnet ends
// under the rule its trackers match now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rules_reloaded_during_a_magnets_metadata_step_are_kept() {
    use crate::settings::repository::SettingsRepositoryQueries;

    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = announcing(&plain("ruled", 7), LINKED);
    let magnet = paused_magnet(&rig, &bytes).await;
    let (reached, at_took) = tokio::sync::oneshot::channel();
    let (go_on, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.took.set(reached, released);
    let resolving = tokio::spawn({
        let service = rig.service.clone();
        async move {
            service
                .resolved(magnet, Bytes::from(bytes), &[], Default::default())
                .await
        }
    });
    at_took.await.unwrap();

    let rule = rig
        .db
        .insert_tracker_rule(
            &TrackerRule {
                transports: Default::default(),
                archive_passwords: Default::default(),
                bound: None,
                id: 0,
                name: "linked".into(),
                host_patterns: vec!["y.invalid".into()],
                seeding: None,
                never_pause: false,
                unpack: None,
                client: None,
                torrent_route: false,
                dht: None,
                webrtc: None,
                pex: None,
                lsd: None,
                encryption: None,
                upload_cap: Default::default(),
                forced: false,
                ssl: None,
            },
            EPOCH_MS,
        )
        .unwrap();
    rig.service.reload_tracker_rules().await.unwrap();

    go_on.send(()).unwrap();
    resolving.await.unwrap().unwrap();
    let live = rig.service.inner.live.lock().await;
    assert!(live[&magnet].record.metainfo.is_some());
    assert_eq!(live[&magnet].rule_id, Some(rule.id));
    drop(live);
    rig.service.stop().await;
}
