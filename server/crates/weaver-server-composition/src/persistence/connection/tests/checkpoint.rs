// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::history::queries::HistoryQueries;
use crate::jobs::feed_verdict::FeedVerdict;
use crate::jobs::graph_checkpoint::JobsGraphCheckpointInternalQueries;
use crate::jobs::graph_checkpoint::{Delta, NodeRow};
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
use crate::persistence::checkpoint_write::{CheckpointControl, CheckpointWrite};
use weaver_server_base::jobs::ids::JobId;

fn checkpoint() -> Delta {
    let mut verdict = FeedVerdict::new("post cannot complete".into());
    verdict.abandoned_files.insert(2);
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
                kind: "root".into(),
                state: "open".into(),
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
    let run = write.run(job, &db, stopped, &permits);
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
            db.try_send_with_retry(command, "checkpoint_probe").unwrap();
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
        label: "following_checkpoint",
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
        incomplete_files: None,
        job_id: other,
        history: Box::new(postgres_sample_history(other)),
        typed_terminal_cause: None,
        failure_kind: None,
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
    db.try_queue_job_write(job, "after_checkpoint", move |db| {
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
    db.try_queue_job_write(job, "own_later_write", move |_| {
        own.send(()).unwrap();
        Ok(())
    })
    .unwrap();
    let (no_lane, no_lane_ran) = oneshot::channel();
    db.try_queue_write("no_lane_write", move |_| {
        no_lane.send(()).unwrap();
        Ok(())
    })
    .unwrap();
    let (others, others_ran) = oneshot::channel();
    db.try_queue_job_write(other, "other_job_write", move |_| {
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
    db.try_queue_archive_job_with_terminal_cause(
        jobs[0],
        postgres_sample_history(jobs[0]),
        None,
        None,
    )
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
            None,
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
        .try_queue_archive_jobs(vec![(jobs[2], postgres_sample_history(jobs[2]))], None)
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
        tokio::task::spawn_blocking(move || db.save_active_job_root_phase(job, "downloading"))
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
