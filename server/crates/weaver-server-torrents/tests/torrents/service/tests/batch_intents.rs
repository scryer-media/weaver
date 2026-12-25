// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A batch pause or resume: its intents are written with the list unlocked,
// the torrents it names claimed meanwhile, and set all at once after it.

use super::magnet_metadata::{edits_waiting, waits_so_far};
use super::*;
use crate::jobs::handle::QueueAction;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::model::QueueEvent;
use crate::torrents::queries::TorrentsQueries;

const EDITED: &str = "http://x.invalid/announce";

type Outcome = BTreeMap<JobId, Result<(), ActionError>>;

// A torrent of one file added, paused or not, with no peer to fetch from.
async fn added(rig: &Rig, name: &str, paused: bool) -> JobId {
    rig.service
        .add_opened(AddRequest {
            paused,
            ..request(AddSource::Metainfo(plain(name, 4)))
        })
        .await
        .unwrap()
}

// The next batch write of intents held before it writes: once it is
// reached, and the release that lets it write.
fn hold_intents(
    rig: &Rig,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached, at) = tokio::sync::oneshot::channel();
    let (go_on, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.intents.set(reached, released);
    (at, go_on)
}

// The batch of `action` over `job_ids`, run on its own task.
fn batch(
    rig: &Rig,
    job_ids: &[JobId],
    action: fn() -> QueueAction,
) -> tokio::task::JoinHandle<Outcome> {
    let service = rig.service.clone();
    let actions = job_ids.iter().map(|&job_id| (job_id, action())).collect();
    tokio::spawn(async move { service.act_many(actions).await })
}

// The listed state of each of `job_ids`.
async fn listed_states(rig: &Rig, job_ids: &[JobId]) -> Vec<TorrentState> {
    rig.service.publish().await;
    let listed = rig.service.torrents(None).await;
    job_ids
        .iter()
        .map(|job_id| {
            listed
                .iter()
                .find(|view| view.job_id == *job_id)
                .unwrap()
                .state
        })
        .collect()
}

async fn kept(rig: &Rig, job_id: JobId) -> (KeptIntent, KeptIntent) {
    let live = rig.service.inner.live.lock().await[&job_id].record.kept;
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap().kept;
    (live, stored)
}

// An edit of `job_id` on its own task: its answer, and the intent the
// torrent held as it returned.
fn edit_of(
    rig: &Rig,
    job_id: JobId,
) -> tokio::task::JoinHandle<(Result<(), ActionError>, KeptIntent)> {
    let service = rig.service.clone();
    tokio::spawn(async move {
        let made = service
            .add_trackers(job_id, vec![vec![EDITED.to_owned()]])
            .await;
        let kept = service.inner.live.lock().await[&job_id].record.kept;
        (made, kept)
    })
}

// While a batch's write is held, the passes and the other torrents go on;
// an edit of a torrent it names waits for it and sees its intent; the list
// shows the named torrents as they were until the batch lands, then all
// changed at once.
async fn a_held_batch_holds_up_only_its_torrents(
    paused_before: bool,
    action: fn() -> QueueAction,
    after: KeptIntent,
) {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let named = [
        added(&rig, "a", paused_before).await,
        added(&rig, "b", paused_before).await,
    ];
    let other = added(&rig, "other", true).await;
    let before = listed_states(&rig, &named).await;
    let (at, go_on) = hold_intents(&rig);
    let running = batch(&rig, &named, action);
    at.await.unwrap();

    rig.service.tick().await;
    let mut settled = rig.service.inner.settled.subscribe();
    let turn = *settled.borrow_and_update();
    rig.service.inner.signal.look(other);
    settled.wait_for(|now| *now > turn).await.unwrap();
    let waits = waits_so_far(&rig.service);
    rig.service
        .add_trackers(other, vec![vec![EDITED.to_owned()]])
        .await
        .unwrap();
    assert_eq!(waits_so_far(&rig.service), waits);
    let editing = edit_of(&rig, named[0]);
    edits_waiting(&rig.service, waits + 1).await;
    assert!(!editing.is_finished());
    assert_eq!(listed_states(&rig, &named).await, before);
    for job_id in named {
        assert_ne!(kept(&rig, job_id).await.0, after);
    }

    go_on.send(()).unwrap();
    let outcome = running.await.unwrap();
    for job_id in named {
        assert!(matches!(outcome.get(&job_id), Some(Ok(()))), "{outcome:?}");
        assert_eq!(kept(&rig, job_id).await, (after, after));
    }
    let (made, seen) = editing.await.unwrap();
    made.unwrap();
    assert_eq!(seen, after);
    let now = listed_states(&rig, &named).await;
    assert!(now.iter().all(|state| *state == now[0]), "{now:?}");
    assert_ne!(now, before);
    rig.service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_batch_pause_holds_up_only_its_torrents() {
    a_held_batch_holds_up_only_its_torrents(
        false,
        || QueueAction::Pause,
        KeptIntent::Intent(TorrentIntent::Paused),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_batch_resume_holds_up_only_its_torrents() {
    a_held_batch_holds_up_only_its_torrents(
        true,
        || QueueAction::Resume,
        KeptIntent::Intent(TorrentIntent::Resumed),
    )
    .await;
}

// A batch pause whose write fails sets nothing, answers each torrent with
// the write's error, and lets an edit that waited for it go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_pause_whose_write_fails_sets_nothing() {
    use crate::persistence::sql_runtime::SqlRuntime;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let named = [added(&rig, "a", false).await, added(&rig, "b", false).await];
    let refuse = format!(
        "CREATE TRIGGER refuse_intent BEFORE UPDATE OF state ON torrents \
         WHEN NEW.job_id = {} BEGIN SELECT RAISE(FAIL, 'refused'); END",
        named[0].0
    );
    let datastore = rig.db.datastore();
    rig.db
        .run_sql_blocking(async move {
            SqlRuntime::execute(datastore.write_exec(), &refuse, &[]).await?;
            Ok(())
        })
        .unwrap();
    let before = listed_states(&rig, &named).await;
    let (at, go_on) = hold_intents(&rig);
    let running = batch(&rig, &named, || QueueAction::Pause);
    at.await.unwrap();
    let waits = waits_so_far(&rig.service);
    let editing = edit_of(&rig, named[1]);
    edits_waiting(&rig.service, waits + 1).await;

    go_on.send(()).unwrap();
    let outcome = running.await.unwrap();
    for job_id in named {
        assert!(
            matches!(outcome.get(&job_id), Some(Err(ActionError::State(_)))),
            "{outcome:?}"
        );
        let resumed = KeptIntent::Intent(TorrentIntent::Resumed);
        assert_eq!(kept(&rig, job_id).await, (resumed, resumed));
    }
    let (made, seen) = editing.await.unwrap();
    made.unwrap();
    assert_eq!(seen, KeptIntent::Intent(TorrentIntent::Resumed));
    assert_eq!(listed_states(&rig, &named).await, before);
    rig.service.stop().await;
}

// A second batch over the same torrents, asked while the first's write is
// held, waits for it and lands after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_batch_over_the_same_torrents_lands_after_the_first() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let named = [added(&rig, "a", false).await, added(&rig, "b", false).await];
    let (at, go_on) = hold_intents(&rig);
    let pausing = batch(&rig, &named, || QueueAction::Pause);
    at.await.unwrap();
    let waits = waits_so_far(&rig.service);
    let resuming = batch(&rig, &named, || QueueAction::Resume);
    edits_waiting(&rig.service, waits + 1).await;
    assert!(!resuming.is_finished());

    go_on.send(()).unwrap();
    let paused = pausing.await.unwrap();
    let resumed = resuming.await.unwrap();
    for job_id in named {
        assert!(matches!(paused.get(&job_id), Some(Ok(()))), "{paused:?}");
        assert!(matches!(resumed.get(&job_id), Some(Ok(()))), "{resumed:?}");
        let last = KeptIntent::Intent(TorrentIntent::Resumed);
        assert_eq!(kept(&rig, job_id).await, (last, last));
    }
    rig.service.stop().await;
}

// A batch pause, then a batch resume, of a seeding torrent, a downloading
// one, a magnet fetching its metainfo and an id that is not here, with
// nothing held: the outcomes, rows, views and script events.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mixed_batch_pause_and_resume_land_whole() {
    let (metainfo, data) = placed_torrent();
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("seeded");
    std::fs::create_dir_all(save.join("placed")).unwrap();
    std::fs::write(save.join("placed/a.bin"), &data).unwrap();
    let (seeding, _) = completed_placed(
        &rig,
        metainfo,
        Placement {
            save_path: Some(save.to_string_lossy().into_owned()),
            ..Placement::default()
        },
    )
    .await;
    let downloading = added(&rig, "down", false).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let magnet = fetching_from(&rig.service, &"fc".repeat(20), port).await;
    let (_announce, _) = heard_event(&listener).await;
    let missing = JobId(999_999);
    let named = [seeding, downloading, magnet, missing];
    rig.db.admitted_so_far().await;

    let mut text = String::new();
    for action in [(|| QueueAction::Pause) as fn() -> QueueAction, || {
        QueueAction::Resume
    }] {
        let outcome = batch(&rig, &named, action).await.unwrap();
        rig.db.admitted_so_far().await;
        rig.service.publish().await;
        text.push_str(&format!("outcome {outcome:?}\n"));
        for job_id in &named[..3] {
            let row = rig.db.get_torrent(*job_id).unwrap().unwrap();
            let view = rig.service.torrent(*job_id).await.unwrap();
            text.push_str(&format!(
                "{} kept {:?} state {:?} paused_by {:?} detail {:?}\n",
                job_id.0,
                row.kept,
                view.state,
                view.paused_by,
                view.detail_words()
            ));
        }
        for event in [QueueEvent::SeedingStopped, QueueEvent::SeedingFinished] {
            let mut env: Vec<_> = rig
                .db
                .queued_script_events(event)
                .into_iter()
                .map(|context| format!("{:?}", context.env))
                .collect();
            env.sort();
            text.push_str(&format!("{event:?} {} {env:?}\n", env.len()));
        }
    }
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 12, "{text}");
    for (at, intent) in [(0, "Paused"), (6, "Resumed")] {
        assert!(
            lines[at].ends_with("Err(NotFound(JobId(999999)))}"),
            "{text}"
        );
        for line in &lines[at + 1..at + 4] {
            assert!(line.contains(&format!("kept Intent({intent})")), "{text}");
        }
        // The seed's pause stopped its seeding once, and nothing after.
        assert!(lines[at + 4].starts_with("SeedingStopped 1 ["), "{text}");
        assert_eq!(lines[at + 5], "SeedingFinished 0 []", "{text}");
    }
    rig.service.stop().await;
}
