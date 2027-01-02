// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use weaver_server_core::history::delete_queue::HistoryDeleteQueueQueries;
use weaver_server_core::operations::async_ops::OperationsAsyncOpsQueries;

use graphql_turbo::Result;
use tokio::sync::Notify;

use crate::jobs::replay::QueueEventReplay;
use crate::jobs::types::PersistedQueueEvent;
use weaver_server_api_core::auth::graphql_error;
use weaver_server_api_types::history::types::{
    AcceptHistoryDeleteInput, AcceptHistoryDeleteMode, HistoryDeleteAcceptance,
};
use weaver_server_api_types::jobs::types::QueueEventKind;
use weaver_server_core::{
    AsyncOperationTargetState, Database, DuplicateIdentityOnDelete, HISTORY_DELETE_BATCH_SIZE,
    HistoryDeleteOperationInsertError, HistoryDeleteOperationRow, HistoryOperationAction,
    SchedulerError, SchedulerHandle, jobs::error::FilesUnsettled,
};

// How a pass over one operation ended.
enum Processed {
    Ended,
    // Some of its targets wait for the stored torrents to be indexed.
    Waiting,
}

#[derive(Clone)]
pub struct HistoryDeleteManager {
    db: Database,
    handle: SchedulerHandle,
    replay: QueueEventReplay,
    wake: Arc<Notify>,
}

impl HistoryDeleteManager {
    pub fn new(db: Database, handle: SchedulerHandle, replay: QueueEventReplay) -> Self {
        let wake = db.history_delete_notification();
        Self {
            db,
            handle,
            replay,
            wake,
        }
    }

    pub fn spawn_worker(&self) {
        let this = self.clone();
        tokio::spawn(async move {
            this.run_worker().await;
        });
    }

    pub(crate) async fn accept_history_delete(
        &self,
        input: AcceptHistoryDeleteInput,
        file_delete_authorized: bool,
    ) -> Result<HistoryDeleteAcceptance> {
        let acceptance = match input.mode {
            AcceptHistoryDeleteMode::Ids => {
                let ids = dedupe_ids(&input.ids);
                if ids.is_empty() {
                    return Err(graphql_error(
                        RefusalCode::InvalidInput,
                        "history delete requires at least one id",
                    ));
                }

                let db = self.db.clone();
                let ids_for_insert = ids.clone();
                let operation_id = tokio::task::spawn_blocking(move || {
                    db.accept_history_delete_ids(
                        &ids_for_insert,
                        input.delete_files,
                        file_delete_authorized,
                    )
                })
                .await
                .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?
                .map_err(map_insert_error)?;

                HistoryDeleteAcceptance {
                    operation_id,
                    accepted_ids: ids.clone(),
                    total_targets: ids.len() as u32,
                }
            }
            AcceptHistoryDeleteMode::AllHistory => {
                let db = self.db.clone();
                let (operation_id, ids) = tokio::task::spawn_blocking(move || {
                    db.accept_all_history_delete(input.delete_files, file_delete_authorized)
                })
                .await
                .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?
                .map_err(map_insert_error)?;

                HistoryDeleteAcceptance {
                    operation_id,
                    accepted_ids: ids.clone(),
                    total_targets: ids.len() as u32,
                }
            }
        };

        self.wake.notify_one();
        Ok(acceptance)
    }

    async fn run_worker(self) {
        let db = self.db.clone();
        if let Err(error) =
            tokio::task::spawn_blocking(move || db.recover_running_history_delete_operations())
                .await
                .map_err(|join_error| graphql_error(RefusalCode::Internal, join_error.to_string()))
                .and_then(|result| {
                    result.map_err(|db_error| {
                        graphql_error(RefusalCode::Internal, db_error.to_string())
                    })
                })
        {
            tracing::error!(error = ?error, "failed to recover background history deletes");
        }

        // The operations with targets that wait for the stored torrents to
        // be indexed (`FilesUnsettled::Indexing`). Each stays running with
        // those targets queued: nothing takes it up before that has ended,
        // which rings `wake`, or the next start, which queues every running
        // operation again.
        let mut waiting = BTreeSet::new();
        loop {
            if !waiting.is_empty() && self.torrents_indexed().await {
                for operation_id in std::mem::take(&mut waiting) {
                    if let Err(error) = self.requeue_operation(operation_id).await {
                        tracing::error!(
                            error = ?error,
                            operation_id,
                            "failed to queue a waiting history delete operation again; the next start does"
                        );
                    }
                }
            }
            let Some(operation) = self.next_operation().await else {
                self.wake.notified().await;
                continue;
            };

            match self.process_operation(operation).await {
                Ok(Processed::Ended) => {}
                Ok(Processed::Waiting) => {
                    waiting.insert(operation.id);
                }
                Err(error) => {
                    tracing::error!(
                        error = ?error,
                        operation_id = operation.id,
                        "history delete worker iteration failed"
                    );
                    if let Err(requeue_error) = self.requeue_operation(operation.id).await {
                        tracing::error!(
                            error = ?requeue_error,
                            operation_id = operation.id,
                            "failed to requeue history delete operation after worker error"
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }

    // Whether every stored torrent is indexed by its files' paths. Not
    // known, they are not.
    async fn torrents_indexed(&self) -> bool {
        use weaver_server_core::torrents::file_paths::TorrentFilePathsQueries;
        let db = self.db.clone();
        match spawn_blocking_with(move || db.file_paths_backfill(), state_error).await {
            Ok(pass) => pass.is_none(),
            Err(error) => {
                tracing::warn!(error = ?error, "could not read whether the stored torrents are indexed");
                false
            }
        }
    }

    async fn next_operation(&self) -> Option<HistoryDeleteOperationRow> {
        let db = self.db.clone();
        match tokio::task::spawn_blocking(move || db.next_history_delete_operation()).await {
            Ok(Ok(operation)) => operation,
            Ok(Err(error)) => {
                tracing::error!(error = %error, "failed to load next history delete operation");
                None
            }
            Err(error) => {
                tracing::error!(error = %error, "failed to join history delete operation lookup");
                None
            }
        }
    }

    async fn requeue_operation(&self, operation_id: u64) -> Result<()> {
        let db = self.db.clone();
        spawn_blocking_with(
            move || db.requeue_history_delete_operation(operation_id),
            state_error,
        )
        .await
    }

    async fn process_operation(&self, operation: HistoryDeleteOperationRow) -> Result<Processed> {
        if operation.action == HistoryOperationAction::Archive {
            self.process_archive_history(operation.id).await?;
            return Ok(Processed::Ended);
        }
        if operation.delete_files && !operation.file_delete_authorized {
            const RESUBMIT_MESSAGE: &str =
                "file deletion was not authorized; resubmit with integration (control) scope";
            let db = self.db.clone();
            spawn_blocking_with(
                move || {
                    db.fail_pending_history_delete_operation_targets(operation.id, RESUBMIT_MESSAGE)
                },
                state_error,
            )
            .await?;

            let db = self.db.clone();
            spawn_blocking_with(
                move || db.finalize_history_delete_operation(operation.id),
                state_error,
            )
            .await?;
            return Ok(Processed::Ended);
        }

        let db = self.db.clone();
        let targets = spawn_blocking_with(
            move || db.list_history_delete_operation_targets(operation.id, operation.delete_files),
            state_error,
        )
        .await?;

        let target_ids = targets
            .iter()
            .map(|target| target.target_id)
            .collect::<Vec<_>>();
        self.mark_targets(
            operation.id,
            target_ids.clone(),
            AsyncOperationTargetState::Running,
            None,
        )
        .await?;

        // Every batch of one operation carries that operation's own choice;
        // a batch never holds targets of two operations.
        let mut waits = false;
        for batch in target_ids.chunks(HISTORY_DELETE_BATCH_SIZE) {
            waits |= self
                .process_batch(
                    operation.id,
                    operation.delete_files,
                    operation.duplicate_identity,
                    batch,
                )
                .await?;
        }
        if waits {
            return Ok(Processed::Waiting);
        }

        let db = self.db.clone();
        spawn_blocking_with(
            move || db.finalize_history_delete_operation(operation.id),
            state_error,
        )
        .await?;

        Ok(Processed::Ended)
    }

    // An archive: its targets run in batches, each settled by the
    // queue with its outcome before the hold on its entries is released, so
    // the revision that release rings finds the result written.
    async fn process_archive_history(&self, operation_id: u64) -> Result<()> {
        let db = self.db.clone();
        let targets = spawn_blocking_with(
            move || db.list_history_delete_operation_targets(operation_id, true),
            state_error,
        )
        .await?;
        let target_ids = targets
            .iter()
            .map(|target| target.target_id)
            .collect::<Vec<_>>();
        self.mark_targets(
            operation_id,
            target_ids.clone(),
            AsyncOperationTargetState::Running,
            None,
        )
        .await?;

        for batch in target_ids.chunks(HISTORY_DELETE_BATCH_SIZE) {
            let job_ids = batch
                .iter()
                .copied()
                .map(weaver_server_core::JobId)
                .collect::<BTreeSet<_>>();
            let now = jiff::Timestamp::now().as_second();
            // A batch the queue could not run fails each of its ids, as a
            // delete batch does; a later archive of any of them is safe.
            if let Err(error) = self
                .handle
                .archive_history_for_operation(operation_id, job_ids, now)
                .await
            {
                let settled = batch
                    .iter()
                    .map(|id| weaver_server_core::ArchiveHistorySettlement {
                        target_id: *id,
                        state: AsyncOperationTargetState::Failed,
                        outcome: weaver_server_core::ArchiveHistoryOutcome::Failed,
                        message: Some(error.to_string()),
                    })
                    .collect::<Vec<_>>();
                let db = self.db.clone();
                spawn_blocking_with(
                    move || db.settle_archive_history_targets(operation_id, &settled),
                    state_error,
                )
                .await?;
            }
        }

        let db = self.db.clone();
        spawn_blocking_with(
            move || db.finalize_history_delete_operation(operation_id),
            state_error,
        )
        .await?;
        Ok(())
    }

    // One history-store operation for the batch, then one target update per
    // distinct result: the clean deletes together, each failure message
    // together. Those whose files wait for the stored torrents to be indexed
    // are queued again, still owed: returns whether there are any.
    async fn process_batch(
        &self,
        operation_id: u64,
        delete_files: bool,
        duplicate_identity: DuplicateIdentityOnDelete,
        batch: &[u64],
    ) -> Result<bool> {
        let job_ids = batch
            .iter()
            .copied()
            .map(weaver_server_core::JobId)
            .collect::<BTreeSet<_>>();
        let result = self
            .handle
            .delete_history_batch_with_identity(job_ids, delete_files, duplicate_identity)
            .await;

        // Targets grouped by the state and message they end in, and every id
        // whose record is gone, which is announced as removed whatever state
        // its target ends in.
        let mut settled: BTreeMap<(bool, Option<String>), Vec<u64>> = BTreeMap::new();
        let mut removed = Vec::new();
        let mut waiting = Vec::new();
        match result {
            Ok(outcome) => {
                for (job_id, deleted) in &outcome.deleted {
                    removed.push(job_id.0);
                    // The record is gone either way. A directory whose marker
                    // stopped matching it was left on disk, and the target
                    // says which rather than claiming a clean delete; a
                    // cleanup that failed fails the target with its error.
                    let entry = match deleted {
                        Ok(deleted) => (true, left_in_place_note(deleted)),
                        Err(error) => (
                            false,
                            Some(format!("record deleted; cleanup did not finish: {error}")),
                        ),
                    };
                    settled.entry(entry).or_default().push(job_id.0);
                }
                for (job_id, error) in &outcome.refused {
                    let entry = match error {
                        SchedulerError::JobNotFound(_) => {
                            removed.push(job_id.0);
                            (true, None)
                        }
                        SchedulerError::FilesUnsettled(FilesUnsettled::Indexing) => {
                            waiting.push(job_id.0);
                            continue;
                        }
                        error => (false, Some(error.to_string())),
                    };
                    settled.entry(entry).or_default().push(job_id.0);
                }
            }
            Err(error) => {
                settled
                    .entry((false, Some(error.to_string())))
                    .or_default()
                    .extend_from_slice(batch);
            }
        }

        for ((completed, message), ids) in settled {
            let state = if completed {
                AsyncOperationTargetState::Completed
            } else {
                AsyncOperationTargetState::Failed
            };
            self.mark_targets(operation_id, ids, state, message).await?;
        }
        let waits = !waiting.is_empty();
        if waits {
            self.mark_targets(
                operation_id,
                waiting,
                AsyncOperationTargetState::Queued,
                None,
            )
            .await?;
        }
        removed.sort_unstable();
        for id in removed {
            self.replay
                .append(PersistedQueueEvent {
                    occurred_at_ms: jiff::Timestamp::now().as_millisecond(),
                    kind: QueueEventKind::ItemRemoved,
                    item_id: Some(id),
                    item: None,
                    state: None,
                    previous_state: None,
                    attention: None,
                    global_state: None,
                })
                .await;
        }
        Ok(waits)
    }

    async fn mark_targets(
        &self,
        operation_id: u64,
        target_ids: Vec<u64>,
        state: AsyncOperationTargetState,
        message: Option<String>,
    ) -> Result<()> {
        let db = self.db.clone();
        spawn_blocking_with(
            move || {
                db.mark_history_delete_targets_state(
                    operation_id,
                    &target_ids,
                    state,
                    message.as_deref(),
                )
            },
            state_error,
        )
        .await
    }
}

fn left_in_place_note(outcome: &weaver_server_core::HistoryDeleteOutcome) -> Option<String> {
    if outcome.left_in_place.is_empty() {
        return None;
    }
    let dirs: Vec<String> = outcome
        .left_in_place
        .iter()
        .map(ToString::to_string)
        .collect();
    Some(format!(
        "record deleted; working directory left in place: {}",
        dirs.join(", ")
    ))
}

fn dedupe_ids(ids: &[u64]) -> Vec<u64> {
    let mut seen = BTreeSet::new();
    let mut ordered = Vec::with_capacity(ids.len());
    for &id in ids {
        if seen.insert(id) {
            ordered.push(id);
        }
    }
    ordered
}

fn map_insert_error(error: HistoryDeleteOperationInsertError) -> graphql_turbo::Error {
    match error {
        HistoryDeleteOperationInsertError::EmptyTargets => {
            graphql_error(RefusalCode::InvalidInput, error.to_string())
        }
        HistoryDeleteOperationInsertError::MissingRows
        | HistoryDeleteOperationInsertError::LockedTargets
        | HistoryDeleteOperationInsertError::NoHistoryRows => {
            graphql_error(RefusalCode::Conflict, error.to_string())
        }
        HistoryDeleteOperationInsertError::State(state_error) => graphql_error(
            weaver_server_api_core::observability::state_code(&state_error),
            state_error.to_string(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_core::history::delete_queue::HistoryDeleteQueueQueries;
    use weaver_server_core::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
    use weaver_server_core::history::queries::HistoryQueries;
    use weaver_server_core::operations::async_ops::OperationsAsyncOpsQueries;
    use weaver_server_core::settings::service::SettingsServiceQueries;
    use weaver_server_core::{JobHistoryRow, JobId};
    use weaver_server_disk::store::Location;

    fn history(job_id: u64) -> JobHistoryRow {
        JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: weaver_server_core::Protocol::Nzb,
            job_id,
            job_hash: None,
            name: format!("job-{job_id}"),
            status: weaver_server_core::jobs::model::HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: 1,
            downloaded_bytes: 1,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: None,
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        }
    }

    async fn manager_with_idle_pipeline(
        db: &Database,
    ) -> (
        HistoryDeleteManager,
        weaver_server_core::Pipeline,
        tempfile::TempDir,
    ) {
        manager_with_idle_pipeline_announcing(db, QueueEventReplay::new(1)).await
    }

    async fn manager_with_idle_pipeline_announcing(
        db: &Database,
        replay: QueueEventReplay,
    ) -> (
        HistoryDeleteManager,
        weaver_server_core::Pipeline,
        tempfile::TempDir,
    ) {
        let root = tempfile::tempdir().unwrap();
        let mut settings = db.load_config().unwrap();
        settings.data_dir = root.path().display().to_string();
        settings.intermediate_dir = Some(root.path().join("intermediate").display().to_string());
        settings.complete_dir = Some(root.path().join("complete").display().to_string());
        let config = Arc::new(tokio::sync::RwLock::new(settings));
        let (pipeline, handle, _) =
            weaver_server_core::pipeline::test_support::idle_pipeline(db.clone(), config).await;
        (
            HistoryDeleteManager::new(db.clone(), handle, replay),
            pipeline,
            root,
        )
    }

    #[tokio::test]
    async fn a_record_deleted_before_its_cleanup_failed_is_announced_and_fails_its_target() {
        let db = Database::open_in_memory().unwrap();
        let replay = QueueEventReplay::new(8);
        let (manager, _pipeline, root) =
            manager_with_idle_pipeline_announcing(&db, replay.clone()).await;
        // Both records go in the delete transaction; 21's directory then
        // fails to come off disk: a script still running holds its cleanup at
        // the script-stop barrier, and the directory is handed to another job
        // before the barrier lifts.
        let mut dirs = BTreeMap::new();
        for id in [21, 22] {
            let output_dir = root
                .path()
                .join("intermediate")
                .join(format!("history-{id}"));
            tokio::fs::create_dir_all(&output_dir).await.unwrap();
            tokio::fs::write(
                weaver_server_core::jobs::working_dir::working_dir_marker_path(&Location::local(
                    &output_dir,
                )),
                [],
            )
            .await
            .unwrap();
            let mut row = history(id);
            row.output_dir = Some(output_dir.display().to_string());
            db.insert_job_history(&row).unwrap();
            dirs.insert(id, output_dir);
        }
        let running = weaver_server_core::post_processing::events::hold_test_event_run(
            &db,
            21,
            "history-cleanup-barrier",
        );
        let operation_id = db
            .insert_history_delete_operation(&[21, 22], false, false)
            .unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();

        let processed = tokio::spawn(async move { manager.process_operation(operation).await });
        let waited = db.clone();
        weaver_server_core::post_processing::events::wait_for_test_script_change(&waited, || {
            waited.get_job_history(21).unwrap().is_none()
        })
        .await;
        tokio::fs::write(
            weaver_server_core::jobs::working_dir::working_dir_marker_path(&Location::local(
                &dirs[&21],
            )),
            format!("weaver-job-v1:{}:{}\n", 99_999, "0".repeat(64)),
        )
        .await
        .unwrap();
        drop(running);
        processed.await.unwrap().unwrap();

        let removed: Vec<u64> = replay
            .replay_after(None)
            .await
            .unwrap()
            .into_iter()
            .filter(|notification| notification.event.kind == QueueEventKind::ItemRemoved)
            .filter_map(|notification| notification.event.item_id)
            .collect();
        assert_eq!(
            removed,
            vec![21, 22],
            "a record that is gone is announced removed, whatever its cleanup did"
        );
        let state = db.list_history_delete_row_states(&[21, 22]).unwrap();
        assert!(!state.contains_key(&22));
        assert_eq!(state[&21].state, AsyncOperationTargetState::Failed);
        let message = state[&21].error_message.as_deref().unwrap();
        assert!(message.contains("record deleted"), "{message}");
        assert!(message.contains("no longer belongs"), "{message}");
        let summaries = db.list_history_delete_operations(false).unwrap();
        assert_eq!(summaries[0].id, operation_id);
        assert_eq!(
            summaries[0].state,
            weaver_server_core::AsyncOperationState::CompletedWithErrors
        );
        assert!(dirs[&21].exists());
        assert!(!dirs[&22].exists());
    }

    // A removed torrent's files that another torrent may list: until every
    // stored torrent is indexed by its paths, the entry and the files stay
    // and the delete stays owed, others going on meanwhile. Once they are,
    // the worker ends it.
    #[tokio::test]
    async fn a_delete_waits_for_the_stored_torrents_to_be_indexed() {
        use weaver_server_core::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
        use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};
        let db = Database::open_in_memory().unwrap();
        let root = tempfile::tempdir().unwrap();
        let (gone, theirs) = (root.path().join("gone"), root.path().join("theirs"));
        std::fs::create_dir(&gone).unwrap();
        let file = gone.join("a.bin");
        std::fs::write(&file, b"payload").unwrap();
        weaver_server_core::jobs::working_dir::mark_weaver_owned_output_dir(
            &Location::local(&gone),
            JobId(41),
        )
        .unwrap();
        let path = |path: &std::path::Path| path.to_string_lossy().into_owned();

        let mut row = history(41);
        row.protocol = weaver_server_core::Protocol::Torrent;
        row.output_dir = Some(path(&gone));
        db.insert_job_history(&row).unwrap();
        db.insert_job_history(&history(42)).unwrap();
        // A torrent stored before its paths were indexed.
        let stored = weaver_server_core::torrents::test_fixture::torrent(7, Some([7; 20]), None);
        db.insert_torrent(&stored, &[]).unwrap();
        let _ = db
            .set_torrent_metainfo(
                JobId(7),
                Some([7; 20]),
                None,
                "other",
                b"d4:infod6:lengthi700e4:name5:b.bin12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaaee",
                false,
                Some(path(&theirs).as_str()),
                None,
                &[],
                &[],
                None,
                &[], &Default::default(),)
            .unwrap();
        let sql = db.datastore();
        SqlRuntime::execute(sql.write_exec(), "DELETE FROM torrent_file_paths", &[])
            .await
            .unwrap();
        SqlRuntime::execute(
            sql.write_exec(),
            "INSERT INTO job_history_files (job_id, path, whole) VALUES (41, {}, {})",
            &[SqlArg::Text(path(&file)), SqlArg::Bool(true)],
        )
        .await
        .unwrap();

        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        let owed = db
            .insert_history_delete_operation(&[41], true, true)
            .unwrap();
        manager.spawn_worker();
        let state = |id: u64| {
            db.list_history_delete_operations(false)
                .unwrap()
                .into_iter()
                .find(|operation| operation.id == id)
                .map(|operation| operation.state)
        };
        let other = db
            .insert_history_delete_operation(&[42], false, false)
            .unwrap();
        db.history_delete_notification().notify_one();
        while state(other) != Some(weaver_server_core::AsyncOperationState::Completed) {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            state(owed),
            Some(weaver_server_core::AsyncOperationState::Running)
        );
        assert_eq!(
            db.list_history_delete_row_states(&[41]).unwrap()[&41].state,
            AsyncOperationTargetState::Queued
        );
        assert!(db.get_job_history(41).unwrap().is_some());
        assert!(file.is_file());

        weaver_server_core::operations::recovery::index_torrent_paths(db.clone()).await;
        while state(owed) != Some(weaver_server_core::AsyncOperationState::Completed) {
            tokio::task::yield_now().await;
        }
        assert!(db.get_job_history(41).unwrap().is_none());
        assert!(!file.exists());
    }

    #[tokio::test]
    async fn a_refused_id_fails_alone_and_the_rest_of_its_batch_completes() {
        let db = Database::open_in_memory().unwrap();
        for id in [11, 12, 13] {
            db.insert_job_history(&history(id)).unwrap();
        }
        db.insert_history_delete_operation(&[11, 12, 13], false, false)
            .unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();
        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        manager
            .handle
            .add_job(
                JobId(12),
                weaver_server_core::JobSpec {
                    name: "Active fixture".into(),
                    password: None,
                    category: None,
                    metadata: Default::default(),
                    files: vec![],
                    total_bytes: 0,
                },
                std::path::PathBuf::from("fixture.nzb"),
                vec![],
            )
            .await
            .unwrap();
        db.delete_job_history(13).unwrap();
        manager.process_operation(operation).await.unwrap();

        // Completed targets drop out of the row states; only the refusal stays.
        let state = db.list_history_delete_row_states(&[11, 12, 13]).unwrap();
        assert!(!state.contains_key(&11));
        assert!(!state.contains_key(&13));
        assert_eq!(state[&12].state, AsyncOperationTargetState::Failed);
        assert!(
            state[&12]
                .error_message
                .as_deref()
                .unwrap()
                .contains("active")
        );
        assert!(db.get_job_history(12).unwrap().is_some());
    }

    #[tokio::test]
    async fn a_large_delete_finishes_all_targets_without_a_pipeline_turn() {
        let db = Database::open_in_memory().unwrap();
        let ids: Vec<u64> = (1..=(HISTORY_DELETE_BATCH_SIZE as u64 + 1)).collect();
        for id in &ids {
            db.insert_job_history(&history(*id)).unwrap();
        }
        db.insert_history_delete_operation(&ids, false, false)
            .unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();
        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        manager.process_operation(operation).await.unwrap();

        assert!(db.list_history_delete_row_states(&ids).unwrap().is_empty());
        assert_eq!(
            db.list_history_delete_operations(false).unwrap()[0].state,
            weaver_server_core::AsyncOperationState::Completed
        );
    }

    #[tokio::test]
    async fn unproven_file_delete_never_reaches_the_scheduler() {
        let db = Database::open_in_memory().unwrap();
        let output_root = tempfile::tempdir().unwrap();
        let output_dir = output_root.path().join("legacy-output");
        std::fs::create_dir(&output_dir).unwrap();
        std::fs::write(output_dir.join("payload.bin"), b"retain me").unwrap();
        let mut row = history(7);
        row.output_dir = Some(output_dir.to_string_lossy().to_string());
        db.insert_job_history(&row).unwrap();
        let operation_id = db
            .insert_history_delete_operation(&[7], true, false)
            .unwrap();
        let _claimed_before_restart = db.next_history_delete_operation().unwrap().unwrap();
        db.recover_running_history_delete_operations().unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();

        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        let revision = manager.handle.job_revision();
        manager.process_operation(operation).await.unwrap();
        assert_eq!(manager.handle.job_revision(), revision);
        assert!(db.get_job_history(7).unwrap().is_some());
        assert!(output_dir.join("payload.bin").is_file());
        let state = db.list_history_delete_row_states(&[7]).unwrap();
        assert_eq!(state[&7].state, AsyncOperationTargetState::Failed);
        assert_eq!(
            state[&7].error_message.as_deref(),
            Some("file deletion was not authorized; resubmit with integration (control) scope")
        );
        let summaries = db.list_history_delete_operations(false).unwrap();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].id, operation_id);
        assert_eq!(
            summaries[0].state,
            weaver_server_core::AsyncOperationState::CompletedWithErrors
        );
    }

    #[tokio::test]
    async fn authorized_file_delete_survives_recovery_and_removes_its_output() {
        let db = Database::open_in_memory().unwrap();
        let output_root = tempfile::tempdir().unwrap();
        let output_dir = output_root.path().join("authorized-output");
        std::fs::create_dir(&output_dir).unwrap();
        std::fs::write(output_dir.join("payload.bin"), b"delete me").unwrap();
        let mut row = history(8);
        row.output_dir = Some(output_dir.to_string_lossy().to_string());
        db.insert_job_history(&row).unwrap();
        db.insert_history_delete_operation(&[8], true, true)
            .unwrap();
        let _claimed_before_restart = db.next_history_delete_operation().unwrap().unwrap();
        db.recover_running_history_delete_operations().unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();
        assert!(operation.file_delete_authorized);

        weaver_server_core::jobs::working_dir::mark_weaver_owned_output_dir(
            &Location::local(&output_dir),
            weaver_server_core::JobId(8),
        )
        .unwrap();
        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        manager.process_operation(operation).await.unwrap();

        assert!(db.get_job_history(8).unwrap().is_none());
        assert!(!output_dir.exists());
        assert_eq!(
            db.list_history_delete_operations(false).unwrap()[0].state,
            weaver_server_core::AsyncOperationState::Completed
        );
    }

    // Accepting an archive touches no disk. An archive claimed before a
    // restart is queued again and the worker then removes what Weaver owns,
    // stamps that entry, and fails the other with its outcome and message,
    // which the entry shows; the queue revision moves so lists read again.
    #[tokio::test]
    async fn an_archive_survives_a_restart_and_settles_each_entry_on_the_worker() {
        let db = Database::open_in_memory().unwrap();
        let output_root = tempfile::tempdir().unwrap();
        let owned = output_root.path().join("Owned");
        std::fs::create_dir(&owned).unwrap();
        std::fs::write(owned.join("movie.mkv"), b"movie").unwrap();
        weaver_server_core::jobs::working_dir::mark_weaver_owned_output_dir(
            &Location::local(&owned),
            weaver_server_core::JobId(30),
        )
        .unwrap();
        let unmarked = output_root.path().join("Unmarked");
        std::fs::create_dir(&unmarked).unwrap();
        std::fs::write(unmarked.join("theirs.mkv"), b"theirs").unwrap();
        for (id, dir) in [(30, &owned), (31, &unmarked)] {
            let mut row = history(id);
            row.output_dir = Some(dir.to_string_lossy().into_owned());
            db.insert_job_history(&row).unwrap();
        }

        let acceptance = db.accept_archive_history(&[30, 31]).unwrap();
        let operation_id = acceptance.operation_id.unwrap();
        assert!(owned.join("movie.mkv").is_file());
        let _claimed_before_restart = db.next_history_delete_operation().unwrap().unwrap();
        db.recover_running_history_delete_operations().unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();
        assert_eq!(operation.id, operation_id);

        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        let revision = manager.handle.job_revision();
        manager.process_operation(operation).await.unwrap();

        assert!(manager.handle.job_revision() > revision);
        assert!(!owned.exists());
        assert!(unmarked.join("theirs.mkv").is_file());
        assert!(
            db.get_job_history(30)
                .unwrap()
                .unwrap()
                .archived_at
                .is_some()
        );
        assert!(
            db.get_job_history(31)
                .unwrap()
                .unwrap()
                .archived_at
                .is_none()
        );
        let states = db.list_history_delete_row_states(&[30, 31]).unwrap();
        assert!(!states.contains_key(&30));
        let failed = &states[&31];
        assert_eq!(failed.state, AsyncOperationTargetState::Failed);
        assert_eq!(failed.action, HistoryOperationAction::Archive);
        assert_eq!(
            failed.archive_outcome,
            Some(weaver_server_core::ArchiveHistoryOutcome::NotManaged)
        );
        assert!(
            failed
                .error_message
                .as_deref()
                .unwrap()
                .contains(&*unmarked.to_string_lossy())
        );
        assert!(db.next_history_delete_operation().unwrap().is_none());
    }

    // An archive needs no pipeline turn, as a delete does not.
    #[tokio::test]
    async fn an_archive_finishes_when_the_pipeline_has_stopped() {
        let db = Database::open_in_memory().unwrap();
        db.insert_job_history(&history(32)).unwrap();
        db.accept_archive_history(&[32]).unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();
        let (manager, pipeline, _root) = manager_with_idle_pipeline(&db).await;
        drop(pipeline);
        assert!(manager.handle.is_closed());

        manager.process_operation(operation).await.unwrap();

        assert!(
            db.get_job_history(32)
                .unwrap()
                .unwrap()
                .archived_at
                .is_some()
        );
        assert!(db.list_history_delete_row_states(&[32]).unwrap().is_empty());
        assert!(db.next_history_delete_operation().unwrap().is_none());
    }

    #[tokio::test]
    async fn deletion_finishes_when_the_pipeline_has_stopped() {
        let db = Database::open_in_memory().unwrap();
        db.insert_job_history(&history(9)).unwrap();
        db.insert_history_delete_operation(&[9], false, false)
            .unwrap();
        let operation = db.next_history_delete_operation().unwrap().unwrap();
        let (manager, pipeline, _root) = manager_with_idle_pipeline(&db).await;
        drop(pipeline);
        assert!(manager.handle.is_closed());
        manager.process_operation(operation).await.unwrap();
        assert!(db.get_job_history(9).unwrap().is_none());
        assert_eq!(
            db.list_history_delete_operations(false).unwrap()[0].state,
            weaver_server_core::AsyncOperationState::Completed
        );
    }
    #[tokio::test]
    async fn scheduled_pruning_uses_manual_worker_with_per_status_file_authority() {
        use weaver_server_core::bandwidth::PruneFiles;
        let db = Database::open_in_memory().unwrap();
        for (id, status) in [
            (1, weaver_server_core::jobs::model::HistoryStatus::Complete),
            (2, weaver_server_core::jobs::model::HistoryStatus::Failed),
            (3, weaver_server_core::jobs::model::HistoryStatus::Cancelled),
            (4, weaver_server_core::jobs::model::HistoryStatus::Failed),
        ] {
            let mut row = history(id);
            row.status = status;
            db.insert_job_history(&row).unwrap();
        }
        let notification = db.history_delete_notification();
        db.prune_history(
            Some(PruneFiles { delete_files: true }),
            Some(PruneFiles {
                delete_files: false,
            }),
            None,
        )
        .await
        .unwrap();
        notification.notified().await;
        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        let mut removed = BTreeMap::new();
        while let Some(operation) = db.next_history_delete_operation().unwrap() {
            assert_eq!(operation.file_delete_authorized, operation.delete_files);
            for target in db
                .list_history_delete_operation_targets(operation.id, operation.delete_files)
                .unwrap()
            {
                removed.insert(target.target_id, operation.delete_files);
            }
            manager.process_operation(operation).await.unwrap();
        }
        assert_eq!(
            removed,
            [(1, false), (2, true), (4, true)].into_iter().collect()
        );
        assert!(db.get_job_history(3).unwrap().is_some());
        assert_eq!(db.list_history_delete_operations(false).unwrap().len(), 2);
    }

    // Age retention removes the entry through the delete worker and leaves
    // its delivered output on disk, even output Weaver owns.
    #[tokio::test]
    async fn age_retention_removes_the_entry_and_keeps_its_output() {
        const DAY: i64 = 86_400;
        let now = 1_800_000_000;
        let db = Database::open_in_memory().unwrap();
        let output_root = tempfile::tempdir().unwrap();
        let output_dir = output_root.path().join("delivered");
        std::fs::create_dir(&output_dir).unwrap();
        std::fs::write(output_dir.join("payload.bin"), b"keep me").unwrap();
        weaver_server_core::jobs::working_dir::mark_weaver_owned_output_dir(
            &Location::local(&output_dir),
            weaver_server_core::JobId(11),
        )
        .unwrap();
        let mut old = history(11);
        old.completed_at = now - 31 * DAY;
        old.output_dir = Some(output_dir.to_string_lossy().to_string());
        db.insert_job_history(&old).unwrap();
        let mut recent = history(12);
        recent.completed_at = now - DAY;
        db.insert_job_history(&recent).unwrap();

        assert_eq!(db.prune_history_by_age(30, now).unwrap(), 1);
        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        while let Some(operation) = db.next_history_delete_operation().unwrap() {
            assert!(!operation.delete_files);
            manager.process_operation(operation).await.unwrap();
        }

        assert!(db.get_job_history(11).unwrap().is_none());
        assert!(db.get_job_history(12).unwrap().is_some());
        assert!(output_dir.join("payload.bin").is_file());
    }

    // A job admitted with a one-article release named `message_id`, run to
    // completion, its history entry finished at `completed_at`.
    fn admitted_history(db: &Database, message_id: &str, completed_at: i64) -> JobId {
        use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
        let job_id = match db
            .admit_duplicate_submission(&release_request(message_id, 1))
            .unwrap()
        {
            weaver_server_core::DuplicateAdmission::Accepted { job_id, .. } => job_id,
            other => panic!("expected an accepted admission, got {other:?}"),
        };
        db.activate_duplicate_admission(job_id).unwrap();
        let mut row = history(job_id.0);
        row.completed_at = completed_at;
        db.insert_job_history(&row).unwrap();
        job_id
    }

    fn release_request(
        message_id: &str,
        raw_hash_byte: u8,
    ) -> weaver_server_core::DuplicateAdmissionRequest {
        let spec = weaver_server_core::JobSpec {
            name: format!("Release.{message_id}"),
            password: None,
            category: None,
            metadata: Default::default(),
            files: vec![weaver_server_core::FileSpec {
                filename: "payload.rar".into(),
                // This crate names no file role type; the unknown role
                // read from its stored form.
                role: weaver_json::from_str("\"Unknown\"").unwrap(),
                groups: vec![],
                posted_at_epoch: None,
                segments: vec![weaver_server_core::SegmentSpec {
                    ordinal: 0,
                    article_number: 1,
                    bytes: 10,
                    message_ids: weaver_server_core::MessageIds::new(vec![message_id.into()]),
                }],
            }],
            total_bytes: 0,
        };
        weaver_server_core::DuplicateAdmissionRequest {
            evidence: weaver_server_core::FingerprintEvidence::from_validated_spec(
                &spec,
                [raw_hash_byte; 32],
            ),
            mode: weaver_server_core::DuplicateMode::Enforce,
            semantic: None,
            semantic_source: None,
            origin: weaver_server_core::SubmissionOrigin::Api,
            idempotency: None,
            policy: weaver_server_core::DuplicatePolicy::default(),
        }
    }

    // Retention's operation and an operator's are claimed and run apart,
    // each batch with its own operation's targets only: the entry retention
    // pruned keeps its duplicate identity and the same release is still
    // blocked; the entry the operator deleted is forgotten and the same
    // release is admitted again.
    #[tokio::test]
    async fn the_worker_keeps_retention_identity_and_forgets_an_operators() {
        use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
        const DAY: i64 = 86_400;
        let now = 1_800_000_000;
        let db = Database::open_in_memory().unwrap();
        let pruned = admitted_history(&db, "pruned@example", now - 31 * DAY);
        let deleted = admitted_history(&db, "deleted@example", now);

        assert_eq!(db.prune_history_by_age(30, now).unwrap(), 1);
        db.insert_history_delete_operation(&[deleted.0], false, false)
            .unwrap();
        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        let mut ran = Vec::new();
        while let Some(operation) = db.next_history_delete_operation().unwrap() {
            let targets = db
                .list_history_delete_operation_targets(operation.id, operation.delete_files)
                .unwrap()
                .into_iter()
                .map(|target| target.target_id)
                .collect::<Vec<_>>();
            ran.push((operation.duplicate_identity, targets));
            manager.process_operation(operation).await.unwrap();
        }
        assert_eq!(
            ran,
            vec![
                (DuplicateIdentityOnDelete::Keep, vec![pruned.0]),
                (DuplicateIdentityOnDelete::Forget, vec![deleted.0]),
            ]
        );

        assert!(db.get_job_history(pruned.0).unwrap().is_none());
        assert!(db.get_job_history(deleted.0).unwrap().is_none());
        assert!(db.duplicate_snapshot(pruned).unwrap().is_some());
        assert!(db.duplicate_snapshot(deleted).unwrap().is_none());
        assert!(matches!(
            db.admit_duplicate_submission(&release_request("pruned@example", 2))
                .unwrap(),
            weaver_server_core::DuplicateAdmission::Blocked { .. }
        ));
        assert!(matches!(
            db.admit_duplicate_submission(&release_request("deleted@example", 2))
                .unwrap(),
            weaver_server_core::DuplicateAdmission::Accepted { .. }
        ));
    }

    // An archived entry keeps a record of its files; age
    // retention deletes that record with the entry.
    #[tokio::test]
    async fn age_retention_deletes_the_record_of_archived_files() {
        use weaver_server_core::history::output_files::{OutputFile, OutputFileListing};
        const DAY: i64 = 86_400;
        let now = 1_800_000_000;
        let db = Database::open_in_memory().unwrap();
        let mut old = history(13);
        old.completed_at = now - 31 * DAY;
        db.insert_job_history(&old).unwrap();
        let listing = OutputFileListing {
            files: vec![OutputFile {
                rel_path: "payload.bin".into(),
                name: "payload.bin".into(),
                size_bytes: 7,
            }],
            total_count: 1,
            total_bytes: 7,
        };
        weaver_server_core::pipeline::test_support::mark_entry_archived(
            &db,
            JobId(13),
            listing,
            now - 30 * DAY,
        );
        assert_eq!(db.list_archived_history_files(13, 0, 10).unwrap().len(), 1);

        assert_eq!(db.prune_history_by_age(30, now).unwrap(), 1);
        let (manager, _pipeline, _root) = manager_with_idle_pipeline(&db).await;
        while let Some(operation) = db.next_history_delete_operation().unwrap() {
            manager.process_operation(operation).await.unwrap();
        }

        assert!(db.get_job_history(13).unwrap().is_none());
        assert!(
            db.list_archived_history_files(13, 0, 10)
                .unwrap()
                .is_empty()
        );
    }
}
