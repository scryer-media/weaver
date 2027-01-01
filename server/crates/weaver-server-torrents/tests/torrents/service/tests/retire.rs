// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::history::queries::HistoryQueries;
use crate::persistence::WriteLabel;
use crate::torrents::queries::TorrentsQueries;

// A torrent that cannot go on reaches the finished jobs as failed, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_torrent_reaches_the_finished_jobs() {
    let rig = rig(set_clock());
    let queue = queue();
    let state = queue.state().clone();
    rig.service.publish_to(queue);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    let mut changes = state.subscribe_job_changes();
    changes.borrow_and_update();
    rig.service.fail(job_id, "no room".into()).await;
    loop {
        let jobs = state.list_jobs();
        if jobs.iter().any(|job| {
            job.job_id == job_id
                && job.status
                    == JobStatus::Failed {
                        error: crate::jobs::job_failure::JobFailure::torrent_failed("no room"),
                    }
        }) {
            assert_eq!(jobs.len(), 1);
            break;
        }
        changes.changed().await.unwrap();
    }
    assert!(rig.service.torrent(job_id).await.is_none());
}

// The failure a torrent's job ends with has the code of its cause, and the
// cause's own words.
#[test]
fn a_torrents_job_fails_with_the_code_of_its_cause() {
    use crate::jobs::job_failure::JobFailureCode as Code;
    use crate::persistence::StateError;
    use crate::persistence::error::TorrentRowStoreFault;
    use crate::torrents::service::cause::AddInvalid;
    use crate::torrents::service::fault::FailCause;
    use crate::torrents::service::restore::{GiveError, RestoreFault, UnmadeFault};
    use std::io::{Error, ErrorKind};
    use weaver_torrent::{AddEnded, AddFault, RunFault};

    let full = || Error::from(ErrorKind::StorageFull);
    let denied = || Error::from(ErrorKind::PermissionDenied);
    for (cause, code) in [
        (FailCause::NeedsDht, Code::TorrentMetadataMissing),
        (FailCause::NoMetainfo, Code::TorrentMetadataMissing),
        (FailCause::AddedTwice, Code::TorrentConflict),
        (FailCause::NotTaken, Code::TorrentSessionFailed),
        (
            FailCause::Session(AddFault::Storage(anyhow::anyhow!("lantern"))),
            Code::TorrentSessionFailed,
        ),
        (
            FailCause::Session(AddEnded::Taken.into()),
            Code::TorrentSessionFailed,
        ),
        (
            FailCause::Session(AddEnded::Duplicate.into()),
            Code::TorrentConflict,
        ),
        // A disk's error inside the session's is the disk's.
        (
            FailCause::Session(AddFault::Storage(
                anyhow::Error::from(full()).context("lantern"),
            )),
            Code::DiskFull,
        ),
        // So is one that kept the torrent from forgetting its pieces, with
        // what the session was doing in its words.
        (
            FailCause::Session(AddFault::Start(RunFault::NotForgotten(
                anyhow::Error::from(full()).context("lantern").into(),
            ))),
            Code::DiskFull,
        ),
        (
            FailCause::Refused(AddError::State(StateFault::Recheck(
                RunFault::NotForgotten(anyhow::Error::from(full()).context("lantern").into())
                    .into(),
            ))),
            Code::DiskFull,
        ),
        (
            FailCause::Refused(AddError::State(StateFault::PiecesKept(
                RunFault::CheckNotStopped.into(),
            ))),
            Code::TorrentSessionFailed,
        ),
        (
            FailCause::Unmade(UnmadeFault::Files(denied())),
            Code::DiskError,
        ),
        (
            FailCause::Unmade(UnmadeFault::SideStore(full())),
            Code::DiskFull,
        ),
        (FailCause::Unmade(UnmadeFault::Panicked), Code::Internal),
        (
            FailCause::Unmade(UnmadeFault::Held(RestoreFault::Rows(
                StateError::TorrentRow(TorrentRowStoreFault::NoInfohash),
            ))),
            Code::StoreUnavailable,
        ),
        (
            FailCause::Metainfo(GiveError::Store(UnmadeFault::Files(full()))),
            Code::DiskFull,
        ),
        (
            FailCause::Refused(AddError::Invalid(AddInvalid::NotATorrent)),
            Code::TorrentInvalid,
        ),
        (
            FailCause::Refused(AddError::Invalid(AddInvalid::NoCategory("lantern".into()))),
            Code::TorrentFolderUnusable,
        ),
        (
            FailCause::Refused(AddError::Duplicate(JobId(7))),
            Code::TorrentConflict,
        ),
    ] {
        let failure = cause.job_failure();
        assert_eq!(failure.code(), code, "{cause:?}");
        assert_eq!(failure.to_string(), cause.to_string());
    }
}

// The history row of a failed torrent keeps that code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_torrents_history_row_keeps_the_code_of_its_cause() {
    use crate::jobs::job_failure::JobFailureCode;
    use crate::torrents::service::fault::FailCause;

    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    rig.service.fail(job_id, FailCause::NoMetainfo).await;
    let row = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(
        row.failure_cause.unwrap().as_str(),
        JobFailureCode::TorrentMetadataMissing.as_str()
    );
    assert_eq!(
        row.error_message.as_deref(),
        Some("the session did not return the metainfo")
    );
}

// A torrent of `set.rar` whose tee's checkpoint is held: the database
// refuses it for good, and the tee never hears so, so it never lets the
// checkpoint go itself. With `attached`, the torrent is in its session
// first; otherwise it is never handed to one.
async fn held_tee_checkpoint(attached: bool) -> (Rig, JobId, Arc<crate::torrents::tee::Tee>) {
    use crate::persistence::sql_runtime::SqlRuntime;

    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let clock = set_clock();
    let rig = rig(clock.clone());
    if !attached {
        rig.routes.set_down(Some("down"));
    }
    rig.service.open().await.unwrap();
    rig.service.stop_hearing();
    let mut attaches = rig.service.attaches();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set.rar",
            &[("set.rar", archive)],
            128,
            false,
        ))))
        .await
        .unwrap();
    if attached {
        attaches.wait_for(|ended| *ended > 0).await.unwrap();
        assert!(
            rig.service.inner.live.lock().await[&job_id]
                .attached
                .is_some()
        );
    }
    let datastore = rig.db.datastore();
    let refuse = move |sql: &'static str| {
        let datastore = datastore.clone();
        move || async move {
            for event in ["INSERT", "UPDATE"] {
                SqlRuntime::execute(datastore.write_exec(), &sql.replace("{event}", event), &[])
                    .await?;
            }
            Ok(())
        }
    };
    rig.db
        .run_sql_blocking(refuse(
            "CREATE TRIGGER refuse_graph_nodes_{event} BEFORE {event} ON graph_nodes \
             BEGIN SELECT RAISE(ABORT, 'refused for good'); END",
        )())
        .unwrap();
    let tee = tee_of(&rig.service, job_id).await;
    rig.service
        .checkpoint_tee(job_id, Arc::clone(&tee), true)
        .await;
    // A flush answers the held checkpoint's failure once it is held.
    assert!(rig.db.flush_write_queue().await.is_err());
    // Held, it is tried again only when resumed, which nothing does.
    rig.db
        .run_sql_blocking(refuse("DROP TRIGGER refuse_graph_nodes_{event}")())
        .unwrap();
    // Time in its session since its ledger was written: leaving it saves
    // its ledger on its lane.
    clock.advance(std::time::Duration::from_secs(60));
    (rig, job_id, tee)
}

// Nothing of the torrent of `job_id` holds its lane or stands in a flush's
// way: a write on its lane lands, and a flush finds no failure of its
// checkpoint.
async fn nothing_of_it_left(rig: &Rig, job_id: JobId) {
    let (landed, landing) = tokio::sync::oneshot::channel();
    rig.db
        .try_queue_job_write(job_id, WriteLabel::Test, move |_| {
            let _ = landed.send(());
            Ok(())
        })
        .unwrap();
    landing.await.unwrap();
    rig.db.flush_write_queue().await.unwrap();
}

// A torrent that fails while its tee's checkpoint is held leaves nothing
// of it in the writer: the checkpoint ends, the torrent's lane is free
// behind it, and no failure of it stands in a flush's way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_torrent_leaves_no_checkpoint_of_its_tee_behind() {
    let (rig, job_id, _) = held_tee_checkpoint(false).await;
    rig.service.fail(job_id, "no room".into()).await;
    assert!(rig.service.torrent(job_id).await.is_none());
    nothing_of_it_left(&rig, job_id).await;
    rig.service.stop().await;
}

// A torrent in its session that fails, or is removed, while its tee's
// checkpoint is held, ends: its tee is stopped before the saves it makes
// on leaving its session, which wait on its lane, so they land.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attached_torrent_that_fails_with_its_tee_held_ends() {
    let (rig, job_id, _) = held_tee_checkpoint(true).await;
    rig.service.fail(job_id, "no room".into()).await;
    assert!(rig.service.torrent(job_id).await.is_none());
    nothing_of_it_left(&rig, job_id).await;
    rig.service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attached_torrent_removed_with_its_tee_held_ends() {
    let (rig, job_id, _) = held_tee_checkpoint(true).await;
    rig.service.remove(job_id, false).await.unwrap();
    assert!(rig.service.torrent(job_id).await.is_none());
    nothing_of_it_left(&rig, job_id).await;
    rig.service.stop().await;
}

// A torrent whose unpacking ends while its tee's checkpoint is held, here
// with nothing it delivered: placing stops the tee's checkpoints, which
// ends the hold with a failure, and letting go of the tee lets that go, so
// a flush after is answered Ok.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_after_an_unpacking_that_ended_a_held_checkpoint_is_ok() {
    let (rig, job_id, _) = held_tee_checkpoint(false).await;
    assert!(rig.service.place_unpacked(job_id).await);
    let live = rig.service.inner.live.lock().await;
    assert!(live[&job_id].store.as_ref().unwrap().tee().is_none());
    drop(live);
    nothing_of_it_left(&rig, job_id).await;
    rig.service.stop().await;
}

// The attributes a torrent is added with stay with its job, from the queue
// to history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_keeps_the_attributes_it_was_added_with_into_history() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let metadata = vec![
        ("rss.feed_id".to_string(), "4".to_string()),
        ("tier".to_string(), "gold".to_string()),
    ];
    let job_id = rig
        .service
        .add_opened(AddRequest {
            metadata: metadata.clone(),
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    assert_eq!(
        *rig.db.get_torrent(job_id).unwrap().unwrap().metadata,
        *metadata
    );
    let infos = rig.service.job_infos().await;
    assert_eq!(infos.len(), 1);
    assert_eq!(*infos[0].metadata, *metadata);

    rig.service.remove(job_id, false).await.unwrap();
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(history.metadata.to_vec(), metadata);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_private_torrent_short_of_its_goal_is_removed_when_asked_and_kept_from_a_cancel() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let private = metainfo("p", &[("p/a.bin", &[7; 2000])], 1024, true);
    let job_id = rig
        .service
        .add_opened(AddRequest {
            policy_override: Some(SeedingPolicy {
                seed_time_counting: Default::default(),
                ratio_goal: Leaf::Set(1.0),
                seed_time_goal_minutes: Leaf::Inherit,
                inactive_goal_minutes: Leaf::Inherit,
                mode: Leaf::Set(SeedingGoalMode::Any),
                action: Leaf::Set(SeedingAction::Stop),
            }),
            ..request(AddSource::Metainfo(private))
        })
        .await
        .unwrap();
    use crate::jobs::handle::{CancellationOrigin, QueueAction};
    use crate::torrents::status::{GoalKind, GoalLeft, GoalProgress};
    // A cancel Weaver decides on keeps it while its goal is unmet, alone
    // and in a batch.
    for origin in [
        CancellationOrigin::SemanticBad,
        CancellationOrigin::SemanticSuperseded,
    ] {
        let unmet = ActionError::UnmetGoal(GoalLeft::Unmet(vec![GoalProgress {
            kind: GoalKind::Ratio,
            met: false,
            current: 0.0,
            target: 1.0,
        }]));
        assert_eq!(
            rig.service.act(job_id, QueueAction::Cancel(origin)).await,
            Err(unmet.clone())
        );
        let cancelled = rig
            .service
            .act_many(vec![(job_id, QueueAction::Cancel(origin))])
            .await;
        assert_eq!(cancelled.get(&job_id), Some(&Err(unmet)));
        assert!(rig.db.get_torrent(job_id).unwrap().is_some());
    }
    // A cancel the caller asked for is never refused for it.
    let cancelled = rig
        .service
        .act_many(vec![(
            job_id,
            QueueAction::Cancel(CancellationOrigin::UserKeepingFiles),
        )])
        .await;
    assert_eq!(cancelled.get(&job_id), Some(&Ok(())));
    assert_eq!(rig.db.get_torrent(job_id).unwrap(), None);
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(history.status, crate::jobs::model::HistoryStatus::Cancelled);
    assert_eq!(history.protocol, Protocol::Torrent);

    // A public torrent with no goal leaves when asked.
    let public = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("q", 3))))
        .await
        .unwrap();
    rig.service.remove(public, true).await.unwrap();
    assert_eq!(
        rig.service.remove(public, false).await,
        Err(ActionError::NotFound(public))
    );
}
