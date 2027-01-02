// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::history::queries::HistoryQueries;
use crate::jobs::feed_verdict::{FeedStop, FeedVerdict};
use crate::jobs::graph_checkpoint::JobsGraphCheckpointInternalQueries;
use crate::jobs::graph_checkpoint::{Delta, NodeRow};
use crate::jobs::graph_words::{NodeKind, NodeState};
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
use crate::jobs::root_phase::RootPhase;
use crate::persistence::checkpoint_write::{CheckpointControl, CheckpointWrite};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::{StoreFault, WorkerFault};

fn checkpoint() -> Delta {
    let mut verdict = FeedVerdict::new(FeedStop::FirstArticles {
        missing: 10,
        total: 12,
    });
    verdict.abandon_file(2);
    verdict.abandon_article(2, 1);
    Delta {
        feed_verdict: Some(verdict),
        whole: true,
        nodes: BTreeMap::from([(
            0,
            Some(NodeRow {
                node: 0,
                parent: None,
                parent_member: None,
                volumes: None,
                window: None,
                kind: NodeKind::Root.into(),
                state: NodeState::Live.into(),
                reason: None,
                facts_version: 1,
                facts: vec![0],
                winning_password: None,
            }),
        )]),
        ..Delta::default()
    }
}

fn reject_verdict(db: &Database) {
    execute(
        db,
        "CREATE TRIGGER reject_verdict BEFORE UPDATE OF feed_verdict ON active_jobs BEGIN SELECT RAISE(FAIL, 'injected checkpoint failure'); END",
        vec![],
    );
}

#[tokio::test]
async fn checkpoint_cancelled_while_waiting_for_execution_does_not_write() {
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4270);
    db.create_active_job(&postgres_sample_job(job)).unwrap();
    let permits = Arc::new(Semaphore::new(1));
    let held = permits.clone().acquire_owned().await.unwrap();
    let control = CheckpointControl::default();
    let write = CheckpointWrite {
        delta: Some(Arc::new(checkpoint())),
        control: control.clone(),
        blocked: Box::new(|_, _| panic!("cancelled checkpoint must not execute")),
        finished: Box::new(|result| assert!(result.is_err())),
    };
    let (_shutdown, stopped) = watch::channel(false);
    let run = write.run(job, &db, stopped, &permits, |_| {});
    tokio::pin!(run);
    assert!(
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(run.as_mut(), cx))
        })
        .await
        .is_pending()
    );
    control.cancel();
    drop(held);
    assert!(!run.await.unwrap());
    assert!(db.load_graph_checkpoint(job).unwrap().is_none());
}

#[tokio::test]
async fn sqlite_paused_checkpoint_releases_execution_and_abandoned_flush() {
    paused_checkpoints_release_execution(false).await;
}

#[tokio::test]
async fn paused_checkpoints_do_not_exhaust_lane_execution_permits() {
    paused_checkpoints_release_execution(true).await;
}

async fn paused_checkpoints_release_execution(direct_lanes: bool) {
    let db = Database::open_in_memory().unwrap();
    let lanes = direct_lanes.then(|| spawn_lane_writer(&db, 2));
    let enqueue = |command| {
        if let Some((tx, _)) = &lanes {
            tx.try_send(QueuedWrite {
                queued_at: Instant::now(),
                command,
            })
            .unwrap();
        } else {
            db.try_send_with_retry(command, crate::persistence::WriteLabel::Test)
                .unwrap();
        }
    };
    reject_verdict(&db);
    let mut paused = Vec::new();
    // Fill every execution slot with a checkpoint awaiting explicit resume.
    for ordinal in 0..if direct_lanes { 2 } else { 1 } {
        let job = JobId(4260 + ordinal);
        db.create_active_job(&postgres_sample_job(job)).unwrap();
        let control = CheckpointControl::default();
        let retry = control.clone();
        let (blocked, mut failures) = mpsc::unbounded_channel();
        let (finished, completion) = oneshot::channel();
        enqueue(DbWriteCommand::GraphCheckpoint {
            job_id: job,
            prepare: Box::new(move || CheckpointWrite {
                delta: Some(Arc::new(checkpoint())),
                control: retry,
                blocked: Box::new(move |_, _| {
                    blocked.send(()).unwrap();
                }),
                finished: Box::new(move |result| {
                    finished.send(result).unwrap();
                }),
            }),
        });
        failures.recv().await.unwrap();
        paused.push((control, completion));
    }
    let (following, mut followed) = oneshot::channel();
    enqueue(DbWriteCommand::Write {
        label: crate::persistence::WriteLabel::Test,
        lane: Some(WriteLane::Job(4260)),
        op: Box::new(move |db| {
            assert!(db.load_graph_checkpoint(JobId(4260))?.is_some());
            following.send(()).unwrap();
            Ok(())
        }),
        committed: None,
    });
    // A flush that reports a paused checkpoint drops its receiver. Such an
    // abandoned barrier must not hold unrelated jobs behind the paused lane.
    let (reply, abandoned) = oneshot::channel();
    enqueue(DbWriteCommand::Flush { reply });
    drop(abandoned);
    let other = JobId(4269);
    db.create_active_job(&postgres_sample_job(other)).unwrap();
    let (committed, archived) = oneshot::channel();
    enqueue(DbWriteCommand::ArchiveJob {
        left: Default::default(),
        job_id: other,
        history: Box::new(postgres_sample_history(other)),
        typed_terminal_cause: None,
        committed: Some(committed),
    });
    archived.await.unwrap();
    assert!(db.get_job_history(other.0).unwrap().is_some());
    assert!(matches!(
        followed.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(db.load_graph_checkpoint(JobId(4260)).unwrap().is_none());
    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    for (control, completion) in paused {
        control.resume();
        completion.await.unwrap().unwrap();
    }
    followed.await.unwrap();
    if let Some((tx, worker)) = lanes {
        flush_lane_writer(&tx).await;
        drop(tx);
        worker.await.unwrap();
    } else {
        db.flush_write_queue().await.unwrap();
    }
}

#[tokio::test]
async fn permanent_checkpoint_failure_reports_flush_preserves_order_and_replays_atomically() {
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4243);
    db.create_active_job(&postgres_sample_job(job)).unwrap();
    reject_verdict(&db);
    let control = CheckpointControl::default();
    let retry = control.clone();
    let delta = Arc::new(checkpoint());
    let expected = delta.feed_verdict.clone();
    let (completed, completion) = oneshot::channel();
    db.try_queue_graph_checkpoint(job, move || CheckpointWrite {
        delta: Some(delta),
        control: retry,
        blocked: Box::new(|_, _| {}),
        finished: Box::new(move |result| {
            completed.send(result).unwrap();
        }),
    })
    .unwrap();
    let (later, mut observed) = oneshot::channel();
    db.try_queue_job_write(job, WriteLabel::Test, move |db| {
        let rows = db
            .load_graph_checkpoint(job)?
            .expect("checkpoint precedes later writes");
        later.send(rows.feed_verdict).unwrap();
        Ok(())
    })
    .unwrap();

    // This flush begins before the writer necessarily reaches the trigger.
    // It must observe the failure even while queued behind the retry slot.
    let error = db.flush_write_queue().await.unwrap_err();
    assert!(error.to_string().contains("injected checkpoint failure"));
    assert!(matches!(
        observed.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(
        db.load_graph_checkpoint(job).unwrap().is_none(),
        "the failed verdict rolls back the graph rows too"
    );
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) FROM active_jobs WHERE feed_verdict IS NOT NULL",
            vec![]
        ),
        0
    );

    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    assert_eq!(observed.await.unwrap(), expected);
    db.flush_write_queue().await.unwrap();
}

// A checkpoint refused and held keeps its own job's lane and nothing else:
// a write with no lane queued behind it runs, a write for another job
// queued after that one runs, and the job's own later write waits for the
// resume.
#[tokio::test]
async fn a_held_checkpoint_holds_only_its_own_job_behind_it() {
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4270);
    let other = JobId(4271);
    db.create_active_job(&postgres_sample_job(job)).unwrap();
    db.create_active_job(&postgres_sample_job(other)).unwrap();
    reject_verdict(&db);
    let control = CheckpointControl::default();
    let retry = control.clone();
    let (blocked, mut failures) = mpsc::unbounded_channel();
    let (completed, completion) = oneshot::channel();
    db.try_queue_graph_checkpoint(job, move || CheckpointWrite {
        delta: Some(Arc::new(checkpoint())),
        control: retry,
        blocked: Box::new(move |_, _| {
            let _ = blocked.send(());
        }),
        finished: Box::new(move |result| {
            completed.send(result).unwrap();
        }),
    })
    .unwrap();
    failures.recv().await.unwrap();

    let (own, mut own_ran) = oneshot::channel();
    db.try_queue_job_write(job, WriteLabel::Test, move |_| {
        own.send(()).unwrap();
        Ok(())
    })
    .unwrap();
    let (no_lane, no_lane_ran) = oneshot::channel();
    db.try_queue_write(WriteLabel::Test, move |_| {
        no_lane.send(()).unwrap();
        Ok(())
    })
    .unwrap();
    let (others, others_ran) = oneshot::channel();
    db.try_queue_job_write(other, WriteLabel::Test, move |_| {
        others.send(()).unwrap();
        Ok(())
    })
    .unwrap();

    no_lane_ran.await.unwrap();
    others_ran.await.unwrap();
    assert!(matches!(
        own_ran.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    own_ran.await.unwrap();
    db.flush_write_queue().await.unwrap();
}

type Landed = Arc<std::sync::Mutex<Vec<&'static str>>>;

// A write that notes its name in `landed` and then says it ran.
fn land(
    landed: &Landed,
    name: &'static str,
) -> (
    impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static,
    oneshot::Receiver<()>,
) {
    let landed = Arc::clone(landed);
    let (ran, rx) = oneshot::channel();
    let op = move |_: &Database| {
        landed.lock().unwrap().push(name);
        let _ = ran.send(());
        Ok(())
    };
    (op, rx)
}

// Which jobs a write of several lanes ran without, once it ran.
type LeftOut = oneshot::Receiver<BTreeSet<JobId>>;

// A write of two jobs' lanes that notes "both" in `landed` and says which
// jobs it ran without.
fn land_both(
    landed: &Landed,
) -> (
    impl FnOnce(&Database, &BTreeSet<JobId>) -> Result<(), StateError> + Send + 'static,
    LeftOut,
) {
    let landed = Arc::clone(landed);
    let (ran, rx) = oneshot::channel();
    let op = move |_: &Database, left_out: &BTreeSet<JobId>| {
        landed.lock().unwrap().push("both");
        let _ = ran.send(left_out.clone());
        Ok(())
    };
    (op, rx)
}

// A checkpoint that says when it is held and when it ends, and the control
// that lets it go.
// What a checkpoint's write answered.
type Written = oneshot::Receiver<Result<(), Arc<StateError>>>;

fn held_checkpoint() -> (
    CheckpointControl,
    mpsc::UnboundedReceiver<()>,
    Written,
    impl FnOnce() -> CheckpointWrite + Send + 'static,
) {
    let control = CheckpointControl::default();
    let retry = control.clone();
    let (blocked, failures) = mpsc::unbounded_channel();
    let (completed, completion) = oneshot::channel();
    let prepare = move || CheckpointWrite {
        delta: Some(Arc::new(checkpoint())),
        control: retry,
        blocked: Box::new(move |_, _| {
            let _ = blocked.send(());
        }),
        finished: Box::new(move |result| {
            let _ = completed.send(result);
        }),
    };
    (control, failures, completion, prepare)
}

// A write of two jobs' lanes, one of them with a write waiting behind its
// held checkpoint, runs at once for the other job and leaves the held one
// out. The other job's later write lands after it without waiting for the
// hold; a write of no lane queued after all of that passes the held lane
// and lands after them; the held job's later write lands only once its
// checkpoint has ended, after its earlier write.
#[tokio::test]
async fn a_write_of_several_lanes_leaves_out_a_job_behind_a_held_checkpoint() {
    let db = Database::open_in_memory().unwrap();
    let held_job = JobId(4280);
    let other = JobId(4281);
    for job in [held_job, other] {
        db.create_active_job(&postgres_sample_job(job)).unwrap();
    }
    reject_verdict(&db);
    let (control, mut failures, completion, prepare) = held_checkpoint();
    db.try_queue_graph_checkpoint(held_job, prepare).unwrap();
    failures.recv().await.unwrap();

    let landed = Landed::default();
    let (earlier, _) = land(&landed, "earlier");
    db.try_queue_job_write(held_job, WriteLabel::Test, earlier)
        .unwrap();
    let (both, both_ran) = land_both(&landed);
    db.try_queue_jobs_write(&[other, held_job], WriteLabel::Test, both)
        .unwrap();
    let (later_other, later_other_ran) = land(&landed, "later_other");
    db.try_queue_job_write(other, WriteLabel::Test, later_other)
        .unwrap();
    let (later_held, _) = land(&landed, "later_held");
    db.try_queue_job_write(held_job, WriteLabel::Test, later_held)
        .unwrap();

    assert_eq!(both_ran.await.unwrap(), BTreeSet::from([held_job]));
    later_other_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["both", "later_other"]);

    let (no_lane, no_lane_ran) = land(&landed, "no_lane");
    db.try_queue_write(WriteLabel::Test, no_lane).unwrap();
    no_lane_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["both", "later_other", "no_lane"]);

    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    db.flush_write_queue().await.unwrap();
    assert_eq!(
        *landed.lock().unwrap(),
        ["both", "later_other", "no_lane", "earlier", "later_held"]
    );
}

// As above, but the held job's checkpoint is held only after the write of
// two lanes is already waiting behind it: the write is taken while the
// checkpoint is still in flight, and runs for the other job once it is
// held.
#[tokio::test]
async fn a_write_of_several_lanes_leaves_out_a_job_held_while_it_waits() {
    let db = Database::open_in_memory().unwrap();
    let held_job = JobId(4290);
    let other = JobId(4291);
    let marker = JobId(4292);
    for job in [held_job, other, marker] {
        db.create_active_job(&postgres_sample_job(job)).unwrap();
    }
    reject_verdict(&db);
    // Two execution slots: one for the gate below, one for the marker.
    let (tx, worker) = spawn_lane_writer(&db, 2);
    let send = |command| {
        tx.try_send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
        .unwrap();
    };
    // The gate keeps the held job's checkpoint in flight, behind it on its
    // lane, until it opens.
    let (open, gate) = std::sync::mpsc::channel::<()>();
    send(
        lane_write(Some(WriteLane::Job(held_job.0)), move |_| {
            let _ = gate.recv();
            Ok(())
        })
        .command,
    );
    let (control, mut failures, completion, prepare) = held_checkpoint();
    send(DbWriteCommand::GraphCheckpoint {
        job_id: held_job,
        prepare: Box::new(prepare),
    });
    let landed = Landed::default();
    let (earlier, _) = land(&landed, "earlier");
    send(lane_write(Some(WriteLane::Job(held_job.0)), earlier).command);
    let (both, both_ran) = land_both(&landed);
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([WriteLane::Job(held_job.0), WriteLane::Job(other.0)]),
        op: Box::new(both),
    });
    let (later_other, later_other_ran) = land(&landed, "later_other");
    send(lane_write(Some(WriteLane::Job(other.0)), later_other).command);
    let (later_held, _) = land(&landed, "later_held");
    send(lane_write(Some(WriteLane::Job(held_job.0)), later_held).command);
    // Taken in queue order: once the marker runs, every write above has
    // been taken, the write of two lanes behind a checkpoint not yet held.
    let (marked, marker_ran) = oneshot::channel();
    send(
        lane_write(Some(WriteLane::Job(marker.0)), move |_| {
            let _ = marked.send(());
            Ok(())
        })
        .command,
    );
    marker_ran.await.unwrap();
    assert!(landed.lock().unwrap().is_empty());

    open.send(()).unwrap();
    failures.recv().await.unwrap();
    assert_eq!(both_ran.await.unwrap(), BTreeSet::from([held_job]));
    later_other_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["both", "later_other"]);

    let (no_lane, no_lane_ran) = land(&landed, "no_lane");
    send(lane_write(None, no_lane).command);
    no_lane_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["both", "later_other", "no_lane"]);

    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    flush_lane_writer(&tx).await;
    assert_eq!(
        *landed.lock().unwrap(),
        ["both", "later_other", "no_lane", "earlier", "later_held"]
    );
    drop(tx);
    worker.await.unwrap();
}

// A write of no lane taken while a write of two lanes, one of them held,
// is still running for the other: it waits for that write, and once the
// write has run, it lands with the hold still in place, after the write and
// before the held job's writes.
#[tokio::test]
async fn a_barrier_waiting_on_a_write_of_several_lanes_lands_once_it_has_run() {
    let db = Database::open_in_memory().unwrap();
    let held_job = JobId(4300);
    let other = JobId(4301);
    let after = JobId(4302);
    for job in [held_job, other, after] {
        db.create_active_job(&postgres_sample_job(job)).unwrap();
    }
    reject_verdict(&db);
    // A queue of one: a send waits until the writer has taken the command
    // before it, so the barrier below is known to be taken while the write
    // of two lanes still runs.
    let (tx, worker) = spawn_capped_lane_writer(&db, 2, 64, 1);
    let send = |command| {
        tx.send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
    };
    let (control, mut failures, completion, prepare) = held_checkpoint();
    send(DbWriteCommand::GraphCheckpoint {
        job_id: held_job,
        prepare: Box::new(prepare),
    })
    .await
    .unwrap();
    failures.recv().await.unwrap();
    let landed = Landed::default();
    let (earlier, _) = land(&landed, "earlier");
    send(lane_write(Some(WriteLane::Job(held_job.0)), earlier).command)
        .await
        .unwrap();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let (started, running) = oneshot::channel();
    let both = {
        let landed = Arc::clone(&landed);
        move |_: &Database, left_out: &BTreeSet<JobId>| {
            let _ = started.send(left_out.clone());
            let _ = gate.recv();
            landed.lock().unwrap().push("both");
            Ok(())
        }
    };
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([WriteLane::Job(held_job.0), WriteLane::Job(other.0)]),
        op: Box::new(both),
    })
    .await
    .unwrap();
    let (later_held, _) = land(&landed, "later_held");
    send(lane_write(Some(WriteLane::Job(held_job.0)), later_held).command)
        .await
        .unwrap();
    assert_eq!(running.await.unwrap(), BTreeSet::from([held_job]));
    let (no_lane, no_lane_ran) = land(&landed, "no_lane");
    send(lane_write(None, no_lane).command).await.unwrap();
    // Sent once the barrier is taken; it waits in the queue behind it.
    let (after_write, after_ran) = land(&landed, "after");
    send(lane_write(Some(WriteLane::Job(after.0)), after_write).command)
        .await
        .unwrap();
    assert!(landed.lock().unwrap().is_empty());

    open.send(()).unwrap();
    no_lane_ran.await.unwrap();
    after_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["both", "no_lane", "after"]);

    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    flush_lane_writer(&tx).await;
    assert_eq!(
        *landed.lock().unwrap(),
        ["both", "no_lane", "after", "earlier", "later_held"]
    );
    drop(tx);
    worker.await.unwrap();
}

// Writes of several lanes, more than the writer takes at once, each leaving
// out the same held job: each ends with its write, so the held lane's tail
// stays the held checkpoint and the newest such write, and nothing of them
// stays in flight. A write of no lane after each lands while the hold lasts.
#[tokio::test]
async fn a_job_left_out_time_after_time_keeps_one_tail_and_nothing_in_flight() {
    let db = Database::open_in_memory().unwrap();
    let held_job = JobId(4310);
    db.create_active_job(&postgres_sample_job(held_job))
        .unwrap();
    reject_verdict(&db);
    let (control, mut failures, completion, prepare) = held_checkpoint();
    db.try_queue_graph_checkpoint(held_job, prepare).unwrap();
    failures.recv().await.unwrap();
    let in_flight = db.writes_unfinished();
    assert_eq!(in_flight, 1);

    let landed = Landed::default();
    let batches = super::SQLITE_WRITE_QUEUE_CAPACITY + 8;
    for other in 0..batches as u64 {
        let (both, both_ran) = land_both(&landed);
        db.try_queue_jobs_write(&[held_job, JobId(5_000 + other)], WriteLabel::Test, both)
            .unwrap();
        let (no_lane, no_lane_ran) = land(&landed, "no_lane");
        db.try_queue_write(WriteLabel::Test, no_lane).unwrap();
        assert_eq!(both_ran.await.unwrap(), BTreeSet::from([held_job]));
        no_lane_ran.await.unwrap();
        assert_eq!(db.writes_unfinished(), in_flight);
        assert_eq!(db.deepest_lane_tail(), 2);
    }
    assert_eq!(landed.lock().unwrap().len(), 2 * batches);

    let (later_held, later_held_ran) = land(&landed, "later_held");
    db.try_queue_job_write(held_job, WriteLabel::Test, later_held)
        .unwrap();
    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    later_held_ran.await.unwrap();
    db.flush_write_queue().await.unwrap();
    assert_eq!(db.writes_unfinished(), 0);
}

// With the writer taking two writes at once and a held checkpoint one of
// them, more writes of several lanes than that are queued at once against
// the held job: each runs without it, and the writes of other jobs and a
// write of no lane queued after them land while the hold lasts. The held
// job's later write lands once the hold ends.
#[tokio::test]
async fn left_out_writes_past_the_cap_do_not_stall_the_writer() {
    let db = Database::open_in_memory().unwrap();
    let held_job = JobId(4320);
    let other = JobId(4321);
    db.create_active_job(&postgres_sample_job(held_job))
        .unwrap();
    reject_verdict(&db);
    let (tx, worker) = spawn_capped_lane_writer(&db, 2, 2, 64);
    let send = |command| {
        tx.try_send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
        .unwrap();
    };
    let (control, mut failures, completion, prepare) = held_checkpoint();
    send(DbWriteCommand::GraphCheckpoint {
        job_id: held_job,
        prepare: Box::new(prepare),
    });
    failures.recv().await.unwrap();

    let landed = Landed::default();
    let mut ran = Vec::new();
    for job in 4_330..4_335 {
        let (both, both_ran) = land_both(&landed);
        send(DbWriteCommand::LanesWrite {
            label: crate::persistence::WriteLabel::Test,
            lanes: Arc::from([WriteLane::Job(held_job.0), WriteLane::Job(job)]),
            op: Box::new(both),
        });
        ran.push(both_ran);
    }
    let (other_write, other_ran) = land(&landed, "other");
    send(lane_write(Some(WriteLane::Job(other.0)), other_write).command);
    let (no_lane, no_lane_ran) = land(&landed, "no_lane");
    send(lane_write(None, no_lane).command);
    for both_ran in ran {
        assert_eq!(both_ran.await.unwrap(), BTreeSet::from([held_job]));
    }
    other_ran.await.unwrap();
    no_lane_ran.await.unwrap();
    assert_eq!(
        *landed.lock().unwrap(),
        ["both", "both", "both", "both", "both", "other", "no_lane"]
    );
    assert_eq!(db.deepest_lane_tail(), 2);

    let (later_held, _) = land(&landed, "later_held");
    send(lane_write(Some(WriteLane::Job(held_job.0)), later_held).command);
    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    flush_lane_writer(&tx).await;
    assert_eq!(landed.lock().unwrap().last(), Some(&"later_held"));
    drop(tx);
    worker.await.unwrap();
}

// A checkpoint whose refusal callback panics leaves no job held: the panic
// is recorded as its failure, the job leaves the held set, and a write of
// several lanes after it takes the job in.
#[tokio::test]
async fn a_checkpoint_that_panics_leaves_its_job_unheld() {
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4340);
    let other = JobId(4341);
    for job in [job, other] {
        db.create_active_job(&postgres_sample_job(job)).unwrap();
    }
    reject_verdict(&db);
    let mut failures = db.checkpoint_failures.subscribe();
    db.try_queue_graph_checkpoint(job, move || CheckpointWrite {
        delta: Some(Arc::new(checkpoint())),
        control: CheckpointControl::default(),
        blocked: Box::new(|_, _| panic!("refusal callback panics")),
        finished: Box::new(|_| {}),
    })
    .unwrap();
    failures
        .wait_for(|failures| {
            failures.get(&job).is_some_and(|error| {
                matches!(
                    **error,
                    StateError::Database(StoreFault::Worker(WorkerFault::CheckpointPanicked))
                )
            })
        })
        .await
        .unwrap();
    assert!(db.paused_checkpoints.borrow().is_empty());

    let landed = Landed::default();
    let (both, both_ran) = land_both(&landed);
    db.try_queue_jobs_write(&[job, other], WriteLabel::Test, both)
        .unwrap();
    assert_eq!(both_ran.await.unwrap(), BTreeSet::new());
    let (later, later_ran) = land(&landed, "later");
    db.try_queue_job_write(job, WriteLabel::Test, later)
        .unwrap();
    later_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["both", "later"]);
    // A write of no lane runs once every write taken before it has ended.
    let (no_lane, no_lane_ran) = land(&landed, "no_lane");
    db.try_queue_write(WriteLabel::Test, no_lane).unwrap();
    no_lane_ran.await.unwrap();
    assert_eq!(db.writes_unfinished(), 0);
}

// A checkpoint waiting to retry a failure that passes is left out of a write
// of several lanes, as a held one is, while a write of no lane still waits
// for it.
#[tokio::test]
async fn a_write_of_several_lanes_leaves_out_a_job_whose_checkpoint_waits_to_retry() {
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4350);
    let other = JobId(4351);
    for job in [job, other] {
        db.create_active_job(&postgres_sample_job(job)).unwrap();
    }
    // A failure the checkpoint retries and SQLite's own writer does not.
    let rolled_back = Arc::clone(&db.checkpoints_rolled_back);
    rolled_back.store(true, std::sync::atomic::Ordering::Release);
    let mut paused = db.paused_checkpoints.subscribe();
    let control = CheckpointControl::default();
    let retry = control.clone();
    let (completed, completion) = oneshot::channel();
    db.try_queue_graph_checkpoint(job, move || CheckpointWrite {
        delta: Some(Arc::new(checkpoint())),
        control: retry,
        blocked: Box::new(|_, _| panic!("a failure that passes is not refused")),
        finished: Box::new(move |result| {
            let _ = completed.send(result);
        }),
    })
    .unwrap();
    paused
        .wait_for(|paused| paused.get(&job) == Some(&CheckpointPause::Retrying))
        .await
        .unwrap();

    let landed = Landed::default();
    let (both, both_ran) = land_both(&landed);
    db.try_queue_jobs_write(&[job, other], WriteLabel::Test, both)
        .unwrap();
    assert_eq!(both_ran.await.unwrap(), BTreeSet::from([job]));

    let (no_lane, no_lane_ran) = oneshot::channel();
    db.try_queue_write(WriteLabel::Test, move |db| {
        let _ = no_lane.send(db.load_graph_checkpoint(job)?.is_some());
        Ok(())
    })
    .unwrap();
    rolled_back.store(false, std::sync::atomic::Ordering::Release);
    control.resume();
    completion.await.unwrap().unwrap();
    assert!(
        no_lane_ran.await.unwrap(),
        "the write of no lane waited for it"
    );
    assert!(db.paused_checkpoints.borrow().is_empty());
    db.flush_write_queue().await.unwrap();
}

// A write of several lanes whose job lane has an unfinished write that is
// not held waits for it, and then runs with that job in.
#[tokio::test]
async fn a_write_of_several_lanes_waits_for_an_unheld_predecessor_and_takes_its_job_in() {
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 2);
    let send = |command| {
        tx.try_send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
        .unwrap();
    };
    let landed = Landed::default();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let earlier = {
        let landed = Arc::clone(&landed);
        move |_: &Database| {
            let _ = gate.recv();
            landed.lock().unwrap().push("earlier");
            Ok(())
        }
    };
    send(lane_write(Some(WriteLane::Job(4360)), earlier).command);
    let (both, both_ran) = land_both(&landed);
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([WriteLane::Job(4360), WriteLane::Job(4361)]),
        op: Box::new(both),
    });
    let (marker, marker_ran) = land(&landed, "marker");
    send(lane_write(Some(WriteLane::Job(4362)), marker).command);
    marker_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["marker"]);

    open.send(()).unwrap();
    assert_eq!(both_ran.await.unwrap(), BTreeSet::new());
    assert_eq!(*landed.lock().unwrap(), ["marker", "earlier", "both"]);
    flush_lane_writer(&tx).await;
    drop(tx);
    worker.await.unwrap();
}

// A write of several lanes still running holds back a later write on each
// lane it wrote until it ends.
#[tokio::test]
async fn a_running_write_of_several_lanes_holds_back_later_writes_on_its_lanes() {
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 2);
    let send = |command| {
        tx.try_send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
        .unwrap();
    };
    let landed = Landed::default();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let (started, running) = oneshot::channel();
    let both = {
        let landed = Arc::clone(&landed);
        move |_: &Database, _: &BTreeSet<JobId>| {
            let _ = started.send(());
            let _ = gate.recv();
            landed.lock().unwrap().push("both");
            Ok(())
        }
    };
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([WriteLane::Job(4370), WriteLane::Events]),
        op: Box::new(both),
    });
    running.await.unwrap();
    let (later_job, later_job_ran) = land(&landed, "later_job");
    send(lane_write(Some(WriteLane::Job(4370)), later_job).command);
    let (later_events, later_events_ran) = land(&landed, "later_events");
    send(lane_write(Some(WriteLane::Events), later_events).command);
    // One slot is the running write's; the marker takes the other once every
    // write above has been taken.
    let (marker, marker_ran) = land(&landed, "marker");
    send(lane_write(Some(WriteLane::Job(4371)), marker).command);
    marker_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["marker"]);

    open.send(()).unwrap();
    later_job_ran.await.unwrap();
    later_events_ran.await.unwrap();
    let landed = landed.lock().unwrap().clone();
    assert_eq!(landed[..2], ["marker", "both"]);
    assert_eq!(landed.len(), 4);
    flush_lane_writer(&tx).await;
    drop(tx);
    worker.await.unwrap();
}

// A write of several lanes whose op panics frees its lanes: later writes on
// them run, and nothing of it stays in flight.
#[tokio::test]
async fn a_write_of_several_lanes_that_panics_frees_its_lanes() {
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 2);
    let send = |command| {
        tx.try_send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
        .unwrap();
    };
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([WriteLane::Job(4380), WriteLane::Job(4381)]),
        op: Box::new(|_, _| panic!("a write of several lanes panics")),
    });
    let landed = Landed::default();
    let (first, first_ran) = land(&landed, "first");
    send(lane_write(Some(WriteLane::Job(4380)), first).command);
    let (second, second_ran) = land(&landed, "second");
    send(lane_write(Some(WriteLane::Job(4381)), second).command);
    first_ran.await.unwrap();
    second_ran.await.unwrap();
    flush_lane_writer(&tx).await;
    assert_eq!(db.writes_unfinished(), 0);
    drop(tx);
    worker.await.unwrap();
}

// A held job's later write waits through a write of several lanes that left
// the job out and ended: it lands once the held checkpoint has, after it.
#[tokio::test]
async fn a_later_write_waits_through_a_write_that_left_its_job_out() {
    let db = Database::open_in_memory().unwrap();
    let held_job = JobId(4390);
    let other = JobId(4391);
    let marker = JobId(4392);
    for job in [held_job, other, marker] {
        db.create_active_job(&postgres_sample_job(job)).unwrap();
    }
    reject_verdict(&db);
    let (tx, worker) = spawn_lane_writer(&db, 2);
    let send = |command| {
        tx.try_send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
        .unwrap();
    };
    let (control, mut failures, completion, prepare) = held_checkpoint();
    send(DbWriteCommand::GraphCheckpoint {
        job_id: held_job,
        prepare: Box::new(prepare),
    });
    failures.recv().await.unwrap();

    let landed = Landed::default();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let (started, running) = oneshot::channel();
    let both = {
        let landed = Arc::clone(&landed);
        move |_: &Database, left_out: &BTreeSet<JobId>| {
            let _ = started.send(left_out.clone());
            let _ = gate.recv();
            landed.lock().unwrap().push("both");
            Ok(())
        }
    };
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([WriteLane::Job(held_job.0), WriteLane::Job(other.0)]),
        op: Box::new(both),
    });
    assert_eq!(running.await.unwrap(), BTreeSet::from([held_job]));
    // Its tail is the running write, which carries the held checkpoint.
    let later = {
        let landed = Arc::clone(&landed);
        move |db: &Database| {
            if db.load_graph_checkpoint(held_job)?.is_some() {
                landed.lock().unwrap().push("later_held");
            }
            Ok(())
        }
    };
    send(lane_write(Some(WriteLane::Job(held_job.0)), later).command);
    let (marked, marker_ran) = land(&landed, "marker");
    send(lane_write(Some(WriteLane::Job(marker.0)), marked).command);
    marker_ran.await.unwrap();

    open.send(()).unwrap();
    let (no_lane, no_lane_ran) = land(&landed, "no_lane");
    send(lane_write(None, no_lane).command);
    no_lane_ran.await.unwrap();
    assert_eq!(*landed.lock().unwrap(), ["marker", "both", "no_lane"]);

    execute(&db, "DROP TRIGGER reject_verdict", vec![]);
    control.resume();
    completion.await.unwrap().unwrap();
    flush_lane_writer(&tx).await;
    assert_eq!(
        *landed.lock().unwrap(),
        ["marker", "both", "no_lane", "later_held"]
    );
    drop(tx);
    worker.await.unwrap();
}

// A write of several lanes that names a lane twice takes it once; one that
// names none is a barrier.
#[tokio::test]
async fn the_writer_takes_each_lane_of_a_write_once_and_none_as_a_barrier() {
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 2);
    let send = |command| {
        tx.try_send(QueuedWrite {
            queued_at: Instant::now(),
            command,
        })
        .unwrap();
    };
    let landed = Landed::default();
    let (twice, twice_ran) = land_both(&landed);
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([
            WriteLane::Job(4400),
            WriteLane::Job(4400),
            WriteLane::Job(4401),
        ]),
        op: Box::new(twice),
    });
    let (after, after_ran) = land(&landed, "after");
    send(lane_write(Some(WriteLane::Job(4400)), after).command);
    assert_eq!(twice_ran.await.unwrap(), BTreeSet::new());
    after_ran.await.unwrap();

    let (open, gate) = std::sync::mpsc::channel::<()>();
    let earlier = {
        let landed = Arc::clone(&landed);
        move |_: &Database| {
            let _ = gate.recv();
            landed.lock().unwrap().push("earlier");
            Ok(())
        }
    };
    send(lane_write(Some(WriteLane::Job(4402)), earlier).command);
    let (none_done, none_ran) = oneshot::channel();
    let none_op = {
        let landed = Arc::clone(&landed);
        move |_: &Database, _: &BTreeSet<JobId>| {
            landed.lock().unwrap().push("none");
            let _ = none_done.send(());
            Ok(())
        }
    };
    send(DbWriteCommand::LanesWrite {
        label: crate::persistence::WriteLabel::Test,
        lanes: Arc::from([]),
        op: Box::new(none_op),
    });
    let (next, next_ran) = land(&landed, "next");
    send(lane_write(Some(WriteLane::Job(4403)), next).command);
    open.send(()).unwrap();
    none_ran.await.unwrap();
    next_ran.await.unwrap();
    assert_eq!(
        *landed.lock().unwrap(),
        ["both", "after", "earlier", "none", "next"]
    );
    drop(tx);
    worker.await.unwrap();
}

#[tokio::test]
async fn shutdown_reports_unwritten_checkpoint_and_does_not_acknowledge_it() {
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4244);
    db.create_active_job(&postgres_sample_job(job)).unwrap();
    reject_verdict(&db);
    let (completed, completion) = oneshot::channel();
    db.try_queue_graph_checkpoint(job, move || CheckpointWrite {
        delta: Some(Arc::new(checkpoint())),
        control: CheckpointControl::default(),
        blocked: Box::new(|_, _| {}),
        finished: Box::new(move |result| {
            completed.send(result).unwrap();
        }),
    })
    .unwrap();
    assert!(db.flush_write_queue().await.is_err());
    db.stop_checkpoint_retries();
    let error = completion.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("injected checkpoint failure"));
    assert!(db.flush_write_queue().await.is_err());
    assert!(db.load_graph_checkpoint(job).unwrap().is_none());
}

#[tokio::test]
async fn successful_archives_clear_only_their_cancelled_checkpoint_failures() {
    let db = Database::open_in_memory().unwrap();
    reject_verdict(&db);
    let jobs = [JobId(4250), JobId(4251), JobId(4252)];
    for job in jobs {
        db.create_active_job(&postgres_sample_job(job)).unwrap();
        let control = CheckpointControl::default();
        let retry = control.clone();
        let (completed, completion) = oneshot::channel();
        let (blocked, mut failures) = tokio::sync::mpsc::unbounded_channel();
        db.try_queue_graph_checkpoint(job, move || CheckpointWrite {
            delta: Some(Arc::new(checkpoint())),
            control: retry,
            blocked: Box::new(move |_, _| {
                blocked.send(()).unwrap();
            }),
            finished: Box::new(move |result| {
                completed.send(result).unwrap();
            }),
        })
        .unwrap();
        // Observe this job's own failure; an earlier global flush error is
        // not evidence that this attempt reached the writer.
        failures.recv().await.unwrap();
        assert!(db.flush_write_queue().await.is_err());
        control.cancel();
        assert!(completion.await.unwrap().is_err());
    }
    db.try_queue_archive_job_with_terminal_cause(jobs[0], postgres_sample_history(jobs[0]), None)
        .unwrap()
        .await
        .unwrap();
    assert!(db.flush_write_queue().await.is_err());
    assert!(!db.checkpoint_failures.borrow().contains_key(&jobs[0]));
    execute(
        &db,
        "CREATE TRIGGER reject_history BEFORE INSERT ON job_history WHEN NEW.job_id = 4252 BEGIN SELECT RAISE(ABORT, 'injected archive failure'); END",
        vec![],
    );
    let failed = db
        .try_queue_archive_jobs(
            jobs[1..]
                .iter()
                .map(|job| (*job, postgres_sample_history(*job)))
                .collect(),
        )
        .unwrap()
        .await
        .unwrap();
    assert_eq!(failed.len(), 1);
    assert!(failed.contains_key(&jobs[2]));
    assert!(db.flush_write_queue().await.is_err());
    let remaining: Vec<_> = db.checkpoint_failures.borrow().keys().copied().collect();
    assert_eq!(remaining, vec![jobs[2]]);
    execute(&db, "DROP TRIGGER reject_history", vec![]);
    let failed = db
        .try_queue_archive_jobs(vec![(jobs[2], postgres_sample_history(jobs[2]))])
        .unwrap()
        .await
        .unwrap();
    assert!(failed.is_empty());
    db.flush_write_queue().await.unwrap();
    for job in jobs {
        assert!(db.load_graph_checkpoint(job).unwrap().is_none());
        assert!(db.get_job_history(job.0).unwrap().is_some());
    }
}

// The two checkpoint reads are pure reads: with the writer gate held, a
// write parked on it, and the serial writer thread busy with that write,
// both still answer, and with the rows they answer with the gate open.
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_reads_answer_while_a_write_waits_at_the_gate() {
    let db = tokio::task::spawn_blocking(Database::open_in_memory)
        .await
        .unwrap()
        .unwrap();
    let job = JobId(4290);
    let read = |db: Database| {
        tokio::task::spawn_blocking(move || {
            (
                db.has_graph_checkpoint(job).unwrap(),
                db.load_graph_checkpoint(job).unwrap(),
            )
        })
    };
    {
        let db = db.clone();
        tokio::task::spawn_blocking(move || {
            db.create_active_job(&postgres_sample_job(job)).unwrap();
            db.save_graph_checkpoint(job, Arc::new(checkpoint()))
                .unwrap();
        })
        .await
        .unwrap();
    }
    let open = read(db.clone()).await.unwrap();
    assert!(open.0);
    assert!(open.1.is_some());

    let StoreDatastore::Sqlite { writer_gate, .. } = db.datastore() else {
        unreachable!("open_in_memory is SQLite");
    };
    let held = writer_gate.lock().await;
    let parked = {
        let db = db.clone();
        tokio::task::spawn_blocking(move || {
            db.save_active_job_root_phase(job, RootPhase::Downloading)
        })
    };
    writer_gate.until_waiting(1).await;

    let closed = read(db.clone()).await.unwrap();
    assert_eq!(closed, open);

    drop(held);
    parked.await.unwrap().unwrap();
}

// The files of a job streamed from an existing folder ride its checkpoint:
// a whole delta writes them, a delta that does not carry them leaves them as
// they are, one that carries a new set replaces them, a restore reads them
// back, and deleting the job deletes them.
#[test]
fn adopted_files_ride_the_checkpoint_and_go_with_the_job() {
    use crate::jobs::repository::JobsRepositoryQueries;
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4300);
    db.create_active_job(&postgres_sample_job(job)).unwrap();
    let stored = |db: &Database| {
        fetch_i64(
            db,
            "SELECT COUNT(*) AS value FROM job_adopted_files WHERE job_id = {}",
            vec![SqlArg::I64(job.0 as i64)],
        )
    };
    let read_back = |db: &Database| {
        db.load_graph_checkpoint(job)
            .unwrap()
            .unwrap()
            .adopted_files
    };

    let mut whole = checkpoint();
    whole.adopted_files = Some(BTreeSet::from([1, 3]));
    db.save_graph_checkpoint(job, Arc::new(whole)).unwrap();
    assert_eq!(read_back(&db), BTreeSet::from([1, 3]));
    assert_eq!(stored(&db), 2);

    let mut unchanged = checkpoint();
    unchanged.whole = false;
    unchanged.feed_verdict = None;
    assert_eq!(unchanged.adopted_files, None);
    db.save_graph_checkpoint(job, Arc::new(unchanged)).unwrap();
    assert_eq!(read_back(&db), BTreeSet::from([1, 3]));
    assert_eq!(stored(&db), 2);

    let mut changed = checkpoint();
    changed.whole = false;
    changed.feed_verdict = None;
    changed.adopted_files = Some(BTreeSet::from([3]));
    db.save_graph_checkpoint(job, Arc::new(changed)).unwrap();
    assert_eq!(read_back(&db), BTreeSet::from([3]));
    assert_eq!(stored(&db), 1);

    db.delete_active_job(job).unwrap();
    assert_eq!(stored(&db), 0);
}

// A job that never adopted a file writes no row and reads an empty set.
#[test]
fn a_job_with_no_adopted_file_writes_no_adopted_row() {
    let db = Database::open_in_memory().unwrap();
    let job = JobId(4301);
    db.create_active_job(&postgres_sample_job(job)).unwrap();
    db.save_graph_checkpoint(job, Arc::new(checkpoint()))
        .unwrap();
    assert!(
        db.load_graph_checkpoint(job)
            .unwrap()
            .unwrap()
            .adopted_files
            .is_empty()
    );
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM job_adopted_files WHERE job_id = {}",
            vec![SqlArg::I64(job.0 as i64)],
        ),
        0
    );
}
