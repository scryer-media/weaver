// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::observability::{spawn_blocking_with, state_error};
use crate::refusal_code::{RefusalCode, RefusalWord};

use std::collections::{HashMap, HashSet};
use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
use weaver_server_core::operations::async_ops::OperationsAsyncOpsQueries;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;

use base64::Engine;
use graphql_turbo::{Context, ErrorExtensions, Object, Result, UploadValue};

use crate::auth::{CallerIdentity, ControlGuard, ReadGuard, graphql_error};
use crate::history::types::{
    AcceptHistoryDeleteInput, ArchiveHistoryAcceptance, HistoryCommandResult,
    HistoryDeleteAcceptance, HistoryItem,
};
use crate::jobs::batch::{QueueBatchOp, batch_result};
use crate::jobs::staging::{
    StagedUploadManager, classify_upload, normalize_uploaded_nzb_reader, upload_refusal,
};
use crate::jobs::types::{
    CancelJobResult, DuplicateDecisionInfo, DuplicateModeGql, PRIORITY_ATTRIBUTE_KEY,
    PersistedQueueEvent, ProtocolGql, QueueBatchResult, QueueBatchTarget, QueueCommandResult,
    QueueEventKind, QueueMoveKind, QueuePriority, SemanticDuplicateAdmissionInfo,
    SemanticPromotionResult, StageNzbUploadInput, StagedNzbSubmissionResult, StagedNzbUploadResult,
    SubmissionKind, SubmissionResult, SubmissionStatus, SubmitInput, SubmitNzbInput,
    SubmitStagedNzbsInput, SubmitStagedNzbsResult, global_queue_state, queue_item_from_job,
    queue_item_from_submission, submit_metadata, submit_metadata_refusal,
};
use crate::{ScheduledResumeCoordinator, ScheduledResumeError};
use weaver_server_core::ingest::{
    ArchiveReadError, FetchedNzb, Kind, ORIGINAL_TITLE_METADATA_KEY, SubmissionDuplicateOutcome,
    SubmissionOptions, SubmitNzbError, SubmittedJob, classify, fetch_nzb_from_url,
    is_nzb_archive_name, materialize_semantic_promotion, normalize_archive_password_candidate,
    read_nzbs_from_archive, submit_nzb_bytes_with_options, submit_staged_nzb_zstd_with_options,
    submit_staged_prepared_nzb_with_options, submit_uploaded_nzb_reader_with_options,
};
use weaver_server_core::jobs::Protocol;
use weaver_server_core::jobs::class::{AddRefusal, RefusalReason, Submission};
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::jobs::{
    CallerScopedIdempotency, DuplicateAction, DuplicateMode, SemanticDuplicate, SubmissionOrigin,
};
use weaver_server_core::jobs::{HeldClass, Route};
use weaver_server_core::post_processing::hooks::UrlStatus;
use weaver_server_core::proxies::{I2pAddressFault, names_i2p_host};
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::{
    Database, FieldUpdate, JobUpdate, QueueMoveTarget, SchedulerError, SchedulerHandle,
};

/// Longest timed pause, the NZBGet facade's `scheduleresume` bound.
const MAX_RESUME_AFTER_SECS: u64 = 60 * 60 * 24 * 30;

/// Most history ids one `archiveHistory` call takes.
const MAX_ARCHIVE_HISTORY_IDS: usize = 100;

/// `ids` without repeats, each where it first appears.
fn distinct_in_order(ids: Vec<u64>) -> Vec<u64> {
    let mut seen = HashSet::with_capacity(ids.len());
    ids.into_iter().filter(|id| seen.insert(*id)).collect()
}

#[derive(Default)]
pub(crate) struct JobsMutation;

#[Object]
impl JobsMutation {
    /// Analyze an NZB without submitting it. Reads nothing and changes
    /// nothing, so read access suffices; it is a mutation only because file
    /// uploads travel as mutations.
    #[graphql(guard = "ReadGuard")]
    async fn analyze_nzb(
        &self,
        ctx: &Context<'_>,
        input: crate::jobs::support_report::AnalyzeNzbInput,
    ) -> Result<crate::jobs::support_report::SupportReport> {
        crate::jobs::support_report::resolve_analyze_nzb(ctx, input).await
    }

    /// Analyze a torrent without adding it: a .torrent file or a magnet
    /// link. Reads nothing and changes nothing, as `analyzeNzb`.
    #[graphql(guard = "ReadGuard")]
    async fn analyze_torrent(
        &self,
        ctx: &Context<'_>,
        input: crate::jobs::support_report::AnalyzeTorrentInput,
    ) -> Result<crate::jobs::support_report::SupportReport> {
        crate::jobs::support_report::resolve_analyze_torrent(ctx, input).await
    }

    /// Submit an NZB for download through the public integration facade.
    #[graphql(guard = "ControlGuard")]
    async fn submit_nzb(
        &self,
        ctx: &Context<'_>,
        input: SubmitNzbInput,
    ) -> Result<SubmissionResult> {
        submit_from_facade_input(ctx, input).await
    }

    /// Add an NZB or a torrent, told apart by what it holds. Text is an NZB
    /// or torrent URL, a magnet link or an infohash; an upload is an NZB,
    /// torrent or magnet file.
    #[graphql(guard = "ControlGuard")]
    async fn submit(&self, ctx: &Context<'_>, input: SubmitInput) -> Result<SubmissionResult> {
        let caller = caller_identity(ctx)?;
        let mut options = graphql_submission_options(&caller, None, None, None, None, None, None);
        options.add_paused = input.paused;
        options.tags = input.tags.clone();
        let tags = input.tags;
        let category = input.category;
        let (source, filename, source_url) = match (input.text, input.upload) {
            (Some(text), None) => {
                let mut bytes = text.trim().as_bytes().to_vec();
                magnet_within_bound(&bytes)?;
                let mut kind = classify(&bytes);
                let mut source_url = None;
                let mut filename = None;
                if let Kind::Url(url) = kind {
                    // An I2P host is asked for a torrent, on the route its
                    // tracker rule gives it: no other route may carry it.
                    let fetched = if names_i2p_host(&url) {
                        fetch_i2p_torrent(ctx, &url, category.as_deref()).await?
                    } else {
                        fetch_url(ctx, url.as_str(), category.as_deref()).await?
                    };
                    options.supplied_password_candidates =
                        weaver_server_core::ingest::header_archive_password_candidates(
                            fetched.header_passwords.iter().map(String::as_str),
                        );
                    bytes = fetched.bytes;
                    magnet_within_bound(&bytes)?;
                    kind = classify(&bytes);
                    filename = fetched.filename;
                    source_url = Some(url.to_string());
                }
                if goes_to_class(ctx, &kind)? {
                    let mut submission = Submission::of(kind, bytes);
                    submission.category = category.clone();
                    submission.paused = input.paused;
                    submission.unpack = input.unpack;
                    submission.tags = tags;
                    let added = add_to_class(ctx, submission).await;
                    if let Some(url) = source_url {
                        let status = if added.is_ok() {
                            UrlStatus::Success
                        } else {
                            UrlStatus::ScanFailure
                        };
                        raise_url_completed(
                            ctx.data::<Database>()?,
                            &url,
                            category.as_deref(),
                            status,
                        )
                        .await;
                    }
                    return added;
                }
                (NzbSource::Bytes(bytes), filename, source_url)
            }
            (None, Some(upload)) => {
                let upload = upload.value(ctx).map_err(|e| {
                    graphql_error(RefusalCode::InvalidInput, format!("invalid upload: {e}"))
                })?;
                let filename =
                    (!upload.filename.trim().is_empty()).then_some(upload.filename.clone());
                let (kind, decoded) = classify_upload(&upload, true)
                    .await
                    .map_err(upload_refusal)?;
                if goes_to_class(ctx, &kind)? {
                    let bytes = decoded.unwrap_or_else(|| upload.content.to_vec());
                    let mut submission = Submission::of(kind, bytes);
                    submission.category = category;
                    submission.paused = input.paused;
                    submission.unpack = input.unpack;
                    submission.tags = tags;
                    return add_to_class(ctx, submission).await;
                }
                (NzbSource::Upload(upload), filename, None)
            }
            _ => {
                return Err(graphql_error(
                    RefusalCode::InvalidInput,
                    "submit requires exactly one of text or upload",
                ));
            }
        };
        let mut metadata = Vec::new();
        if let Some(existing_dir) = resolve_existing_dir(ctx, input.existing_dir.as_deref()).await?
        {
            metadata.push((
                weaver_server_core::history::attributes::EXISTING_DIR_ATTRIBUTE_KEY.to_string(),
                existing_dir,
            ));
        }
        submit_nzb_source(
            ctx,
            NzbSubmission {
                source,
                filename,
                source_url,
                password: input.password,
                category,
                metadata,
                options,
                client_request_id: None,
            },
        )
        .await
    }
    #[graphql(guard = "ControlGuard")]
    async fn stage_nzb_upload(
        &self,
        ctx: &Context<'_>,
        input: StageNzbUploadInput,
    ) -> Result<StagedNzbUploadResult> {
        let manager = ctx.data::<StagedUploadManager>()?;
        let caller_identity = caller_identity(ctx)?;
        let filename = input.filename.clone();
        let upload = match input.nzb_upload.value(ctx) {
            Ok(upload) => upload,
            Err(error) => {
                return Ok(rejected_stage_upload_result(
                    filename,
                    format!("invalid upload: {error}"),
                ));
            }
        };
        let upload_name = filename
            .clone()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| upload.filename.clone());
        if is_nzb_archive_name(&upload_name) {
            let scan_before_parse = scan_before_parse(ctx).await?;
            return Ok(stage_nzb_archive(
                manager,
                caller_identity,
                upload_name,
                upload,
                scan_before_parse,
            )
            .await);
        }
        // A torrent is not staged: it is added whole, through `submit`. While
        // torrents take no new ones it is refused here, for every client, so
        // its row says so before anything is submitted.
        let kind = match classify_upload(&upload, false).await {
            Ok((kind, _)) => kind,
            Err(error) => return Ok(rejected_stage_upload_result(filename, error.to_string())),
        };
        let refusal = match ctx
            .data::<SchedulerHandle>()?
            .state()
            .classes()
            .route(&kind)
        {
            Ok(Route::Pipeline) => None,
            Ok(Route::Class(intake)) => Some(intake.takes_new().err().map(|refusal| refusal.text)),
            Err(refusal) => Some(Some(refusal.text)),
        };
        if let Some(refusal) = refusal {
            return Ok(StagedNzbUploadResult {
                kind: SubmissionKind::Torrent,
                error: refusal,
                ..rejected_stage_upload_result(filename, String::new())
            });
        }

        let scan_before_parse = scan_before_parse(ctx).await?;
        match manager
            .stage_upload(caller_identity, upload, input.filename, scan_before_parse)
            .await
        {
            Ok(staged) => Ok(StagedNzbUploadResult {
                kind: SubmissionKind::Nzb,
                accepted: true,
                staged_upload_id: Some(staged.staged_upload_id),
                filename: Some(staged.filename),
                display_name: Some(staged.display_name),
                total_files: staged.total_files,
                total_bytes: staged.total_bytes,
                error: None,
                members: Vec::new(),
            }),
            Err(error) => Ok(rejected_stage_upload_result(filename, error.to_string())),
        }
    }
    #[graphql(guard = "ControlGuard")]
    async fn submit_staged_nzbs(
        &self,
        ctx: &Context<'_>,
        input: SubmitStagedNzbsInput,
    ) -> Result<SubmitStagedNzbsResult> {
        if input.staged_upload_ids.is_empty() {
            return Err(graphql_error(
                RefusalCode::InvalidInput,
                "submitStagedNzbs requires at least one staged upload id",
            ));
        }

        let handle = ctx.data::<SchedulerHandle>()?;
        let db = ctx.data::<Database>()?;
        let config = ctx.data::<SharedConfig>()?;
        let manager = ctx.data::<StagedUploadManager>()?;
        let caller_identity = caller_identity(ctx)?;
        let client_request_id = input.client_request_id.clone();
        let mut metadata = submit_metadata(input.attributes, client_request_id.clone())
            .map_err(submit_metadata_refusal)?;
        if let Some(existing_dir) = resolve_existing_dir(ctx, input.existing_dir.as_deref()).await?
        {
            metadata.push((
                weaver_server_core::history::attributes::EXISTING_DIR_ATTRIBUTE_KEY.to_string(),
                existing_dir,
            ));
        }
        let category = input.category.clone();
        let password = input.password.clone();
        let idempotency_key = input.idempotency_key.clone();
        let force = input.force;
        let dupe_key = input.dupe_key.clone();
        let dupe_score = input.dupe_score;
        let dupe_mode = input.dupe_mode;
        let paused = input.paused;
        let tags = input.tags.clone();
        let (entries, missing) =
            manager.take_for_submit(&caller_identity, &input.staged_upload_ids);
        let mut found_by_id = entries
            .into_iter()
            .map(|entry| (entry.id.clone(), entry))
            .collect::<HashMap<_, _>>();
        let missing_ids = missing.into_iter().collect::<HashSet<_>>();
        let mut accepted_count = 0u32;
        let mut results = Vec::with_capacity(input.staged_upload_ids.len());

        for staged_upload_id in input.staged_upload_ids {
            let Some(mut entry) = found_by_id.remove(&staged_upload_id) else {
                let error = if missing_ids.contains(&staged_upload_id) {
                    "staged upload expired; re-add file".to_string()
                } else {
                    "staged upload not found".to_string()
                };
                results.push(StagedNzbSubmissionResult {
                    staged_upload_id,
                    accepted: false,
                    retained: false,
                    status: None,
                    item: None,
                    semantic_duplicate: None,
                    error: Some(error),
                });
                continue;
            };

            let staged_idempotency_key = idempotency_key
                .as_deref()
                .or(client_request_id.as_deref())
                .map(|key| format!("{key}:staged:{staged_upload_id}"));
            let options = SubmissionOptions {
                add_paused: paused,
                tags: tags.clone(),
                ..graphql_submission_options(
                    &caller_identity,
                    None,
                    staged_idempotency_key.as_deref(),
                    force,
                    dupe_key.as_deref(),
                    dupe_score,
                    dupe_mode,
                )
            };

            let original_title = entry.preparation.as_ref().and_then(|preparation| {
                preparation
                    .spec
                    .metadata
                    .iter()
                    .find(|(key, _)| key == ORIGINAL_TITLE_METADATA_KEY)
                    .cloned()
            });
            let mut preparation = entry.preparation.take();
            if preparation.is_none() && !entry.scan_before_parse {
                manager.restore_entry(entry);
                results.push(StagedNzbSubmissionResult {
                    staged_upload_id,
                    accepted: false,
                    retained: false,
                    status: None,
                    item: None,
                    semantic_duplicate: None,
                    error: Some("staged upload is unavailable; re-add file".to_string()),
                });
                continue;
            }
            if let Some(preparation) = &mut preparation {
                preparation.spec.password =
                    normalize_archive_password_candidate(password.as_deref())
                        .or(preparation.spec.password.take());
                preparation.spec.category = category.clone();
                let mut list = metadata.clone();
                if !list
                    .iter()
                    .any(|(key, _)| key == ORIGINAL_TITLE_METADATA_KEY)
                    && let Some(original_title) = original_title
                {
                    list.push(original_title);
                }
                preparation.spec.metadata = list.into();
            }
            let nzb_zstd = std::mem::take(&mut entry.nzb_zstd);
            let restore_nzb_zstd = nzb_zstd.clone();

            let submitted = if let Some(preparation) = preparation {
                submit_staged_prepared_nzb_with_options(
                    db,
                    handle,
                    config,
                    preparation,
                    nzb_zstd,
                    Some(entry.filename.clone()),
                    options,
                )
                .await
            } else {
                submit_staged_nzb_zstd_with_options(
                    db,
                    handle,
                    config,
                    nzb_zstd,
                    Some(entry.filename.clone()),
                    password.clone(),
                    category.clone(),
                    metadata.clone(),
                    options,
                )
                .await
            };
            match submitted {
                Ok(submitted) => {
                    let result = submission_result_from_submitted(
                        handle,
                        client_request_id.clone(),
                        &submitted,
                    )
                    .await;
                    if result.accepted {
                        accepted_count += 1;
                    }
                    results.push(StagedNzbSubmissionResult {
                        staged_upload_id,
                        accepted: result.accepted,
                        retained: false,
                        status: Some(result.status),
                        item: result.item,
                        semantic_duplicate: result.semantic_duplicate,
                        error: None,
                    });
                }
                Err(error) => {
                    let structured = submission_result_from_error(client_request_id.clone(), error);
                    entry.nzb_zstd = restore_nzb_zstd;
                    let retention = entry.rehydrate_preparation().await;
                    let retained = retention.is_ok();
                    if retained {
                        manager.restore_entry(entry);
                    }
                    let (status, semantic_duplicate, mut error) = match structured {
                        Ok(result) => (
                            Some(result.status),
                            result.semantic_duplicate,
                            result.message.unwrap_or_else(|| {
                                result
                                    .error_code
                                    .map_or("submission rejected", |word| word.0.as_str())
                                    .to_string()
                            }),
                        ),
                        Err(error) => (None, None, error.to_string()),
                    };
                    if let Err(retention_error) = retention {
                        error = format!(
                            "{error}; staged upload could not be retained: {retention_error}"
                        );
                    }
                    results.push(StagedNzbSubmissionResult {
                        staged_upload_id,
                        accepted: false,
                        retained,
                        status,
                        item: None,
                        semantic_duplicate,
                        error: Some(error),
                    });
                }
            }
        }

        Ok(SubmitStagedNzbsResult {
            accepted_count,
            client_request_id,
            results,
        })
    }
    #[graphql(guard = "ControlGuard")]
    async fn discard_staged_nzbs(&self, ctx: &Context<'_>, ids: Vec<String>) -> Result<bool> {
        let manager = ctx.data::<StagedUploadManager>()?;
        let caller_identity = caller_identity(ctx)?;
        manager.discard_owned(&caller_identity, &ids);
        Ok(true)
    }
    /// Pause a running job.
    #[graphql(guard = "ControlGuard")]
    async fn pause_job(&self, ctx: &Context<'_>, id: u64) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        handle
            .pause_job(JobId(id))
            .await
            .map_err(crate::observability::scheduler_error)?;
        Ok(true)
    }
    /// Resume a paused job.
    #[graphql(guard = "ControlGuard")]
    async fn resume_job(&self, ctx: &Context<'_>, id: u64) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        handle
            .resume_job(JobId(id))
            .await
            .map_err(crate::observability::scheduler_error)?;
        Ok(true)
    }
    /// Cancel and remove a job.
    #[graphql(guard = "ControlGuard")]
    async fn cancel_job(&self, ctx: &Context<'_>, id: u64) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        handle
            .cancel_job(JobId(id))
            .await
            .map_err(crate::observability::scheduler_error)?;
        Ok(true)
    }
    /// Cancel and remove several jobs in one pipeline command. Each id gets
    /// its own result; a job that cannot be cancelled never holds back the
    /// rest.
    #[graphql(guard = "ControlGuard")]
    async fn cancel_jobs(&self, ctx: &Context<'_>, ids: Vec<u64>) -> Result<Vec<CancelJobResult>> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let outcome = map_scheduler_result(
            handle
                .cancel_jobs(
                    ids.iter().copied().map(JobId).collect(),
                    weaver_server_core::jobs::handle::CancellationOrigin::User,
                )
                .await,
        )?;
        Ok(outcome
            .into_iter()
            .map(|(job_id, result)| match result {
                Ok(()) => CancelJobResult {
                    id: job_id.0,
                    cancelled: true,
                    error_code: None,
                    message: None,
                },
                Err(error) => CancelJobResult {
                    id: job_id.0,
                    cancelled: false,
                    error_code: Some(RefusalWord(crate::jobs::batch::queue_code(&error))),
                    message: Some(error.to_string()),
                },
            })
            .collect())
    }
    /// Reprocess a completed or failed job (re-run post-download stages without re-downloading).
    /// With `noMemoryLimit`, a decode window over the memory profile's ceiling
    /// is granted for this job alone, up to what the machine can hold.
    #[graphql(guard = "ControlGuard")]
    async fn reprocess_job(
        &self,
        ctx: &Context<'_>,
        id: u64,
        password: Option<String>,
        no_memory_limit: Option<bool>,
    ) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        handle
            .reprocess_job_with_options(JobId(id), password, no_memory_limit.unwrap_or(false))
            .await
            .map_err(crate::observability::scheduler_error)?;
        Ok(true)
    }
    /// Re-download a completed or failed job from its persisted NZB under the same job ID.
    #[graphql(guard = "ControlGuard")]
    async fn redownload_job(
        &self,
        ctx: &Context<'_>,
        id: u64,
        password: Option<String>,
    ) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        handle
            .redownload_job_with_password(JobId(id), password)
            .await
            .map_err(crate::observability::scheduler_error)?;
        Ok(true)
    }
    /// Delete completed/failed/cancelled jobs from history.
    /// Integration (control) scope may also delete completed output with `deleteFiles: true`.
    /// Returns the remaining history jobs after deletion.
    #[graphql(guard = "ControlGuard")]
    async fn accept_history_delete(
        &self,
        ctx: &Context<'_>,
        input: AcceptHistoryDeleteInput,
    ) -> Result<HistoryDeleteAcceptance> {
        // ControlGuard authorizes integration callers before durable acceptance.
        let file_delete_authorized = input.delete_files;
        let manager = ctx.data::<crate::history::delete_ops::HistoryDeleteManager>()?;
        manager
            .accept_history_delete(input, file_delete_authorized)
            .await
    }
    /// Delete a completed/failed/cancelled job from history.
    /// Integration (control) scope may also delete completed output with `deleteFiles: true`.
    /// Returns the first page of the remaining history, as `historyItems`
    /// answers with no arguments.
    #[graphql(guard = "ControlGuard")]
    async fn delete_history(
        &self,
        ctx: &Context<'_>,
        id: u64,
        #[graphql(default = false)] delete_files: bool,
    ) -> Result<Vec<HistoryItem>> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?;
        let db = ctx.data::<Database>()?.clone();
        delete_history_ids(handle, replay, [id], delete_files)
            .await
            .map_err(crate::observability::scheduler_error)?;
        first_history_page(ctx, db, handle).await
    }
    /// Explicitly forget durable duplicate identity for a job without deleting history or files.
    #[graphql(guard = "ControlGuard")]
    async fn forget_duplicate_identity(&self, ctx: &Context<'_>, id: u64) -> Result<bool> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || db.forget_duplicate_identity(JobId(id)), state_error).await
    }
    #[graphql(guard = "ControlGuard")]
    async fn mark_duplicate_good(&self, ctx: &Context<'_>, id: u64) -> Result<bool> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || weaver_server_core::post_processing::hooks::mark_history_good(&db, JobId(id)),
            state_error,
        )
        .await
    }

    #[graphql(guard = "ControlGuard")]
    async fn mark_duplicate_bad(
        &self,
        ctx: &Context<'_>,
        id: u64,
    ) -> Result<SemanticPromotionResult> {
        let db = ctx.data::<Database>()?.clone();
        let handle = ctx.data::<SchedulerHandle>()?;
        let candidate = spawn_blocking_with(
            {
                let db = db.clone();
                move || db.semantic_candidate_snapshot(JobId(id))
            },
            state_error,
        )
        .await?;
        if candidate.is_none()
            || candidate.is_some_and(|candidate| {
                matches!(
                    candidate.state,
                    weaver_server_core::SemanticCandidateState::Suppressed
                )
            })
        {
            return Ok(SemanticPromotionResult {
                accepted: false,
                job_id: None,
                message: Some("semantic candidate not found or suppressed".to_string()),
            });
        }
        if let Ok(info) = handle.get_job(JobId(id))
            && !matches!(
                (info.download_state, info.post_state),
                (
                    weaver_server_core::DownloadState::Queued
                        | weaver_server_core::DownloadState::Downloading,
                    weaver_server_core::PostState::Idle
                )
            )
        {
            return Ok(SemanticPromotionResult {
                accepted: false,
                job_id: None,
                message: Some(
                    "semantic mark-bad cannot interrupt post-processing or a paused job"
                        .to_string(),
                ),
            });
        }
        // The scheduler performs the same check in its command loop. Keep the
        // database unchanged unless that final, race-free cancellation succeeds.
        match handle.cancel_semantic_bad(JobId(id)).await {
            Ok(()) | Err(SchedulerError::JobNotFound(_)) => {}
            Err(SchedulerError::Conflict(cause)) => {
                return Ok(SemanticPromotionResult {
                    accepted: false,
                    job_id: None,
                    message: Some(cause.to_string()),
                });
            }
            Err(error) => return Err(graphql_error(RefusalCode::Conflict, error.to_string())),
        }
        let marked = spawn_blocking_with(
            {
                let db = db.clone();
                move || db.mark_semantic_candidate_bad(JobId(id))
            },
            state_error,
        )
        .await?;
        if !marked {
            return Ok(SemanticPromotionResult {
                accepted: false,
                job_id: None,
                message: Some("semantic candidate not found or already suppressed".to_string()),
            });
        }
        materialize_claim_for_api(&db, handle, JobId(id)).await
    }

    #[graphql(guard = "ControlGuard")]
    async fn promote_duplicate_candidate(
        &self,
        ctx: &Context<'_>,
        id: u64,
    ) -> Result<SemanticPromotionResult> {
        let db = ctx.data::<Database>()?.clone();
        let handle = ctx.data::<SchedulerHandle>()?;
        materialize_claim_for_api(&db, handle, JobId(id)).await
    }
    /// Delete multiple completed/failed/cancelled jobs from history by ID.
    /// Integration (control) scope may also delete completed output with `deleteFiles: true`.
    /// Returns the first page of the remaining history, as `historyItems`
    /// answers with no arguments.
    #[graphql(guard = "ControlGuard")]
    async fn delete_history_batch(
        &self,
        ctx: &Context<'_>,
        ids: Vec<u64>,
        #[graphql(default = false)] delete_files: bool,
    ) -> Result<Vec<HistoryItem>> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?;
        let db = ctx.data::<Database>()?.clone();
        delete_history_ids(handle, replay, ids, delete_files)
            .await
            .map_err(crate::observability::scheduler_error)?;
        first_history_page(ctx, db, handle).await
    }
    /// Archive up to 100 history entries: remove their files and keep the
    /// entries and their stored NZBs. Only folders Weaver manages are
    /// removed. The request only queues the work and answers one result per
    /// distinct id, in the order given; the files go in the background. Each
    /// accepted entry then shows `archivedAt`, or a failed `deleteOperation`
    /// with `action: ARCHIVE`, its `archiveOutcome` and message.
    #[graphql(guard = "ControlGuard")]
    async fn archive_history(
        &self,
        ctx: &Context<'_>,
        ids: Vec<u64>,
    ) -> Result<ArchiveHistoryAcceptance> {
        let ids = distinct_in_order(ids);
        if ids.is_empty() || ids.len() > MAX_ARCHIVE_HISTORY_IDS {
            return Err(graphql_error(
                RefusalCode::InvalidInput,
                format!("give between 1 and {MAX_ARCHIVE_HISTORY_IDS} history ids"),
            ));
        }
        let db = ctx.data::<Database>()?.clone();
        let acceptance =
            spawn_blocking_with(move || db.accept_archive_history(&ids), state_error).await?;
        Ok(ArchiveHistoryAcceptance::from_core(acceptance))
    }
    /// Delete all completed/failed/cancelled jobs from history.
    /// Integration (control) scope may also delete completed output with `deleteFiles: true`.
    /// Returns the first page of what history still holds, as `historyItems`
    /// answers with no arguments.
    #[graphql(guard = "ControlGuard")]
    async fn delete_all_history(
        &self,
        ctx: &Context<'_>,
        #[graphql(default = false)] delete_files: bool,
    ) -> Result<Vec<HistoryItem>> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let db = ctx.data::<Database>()?.clone();
        let lookup_db = db.clone();
        let mut ids =
            spawn_blocking_with(move || lookup_db.list_all_history_job_ids(), state_error).await?;
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        let finished = |status: &weaver_server_core::JobStatus| {
            matches!(
                status,
                weaver_server_core::JobStatus::Complete
                    | weaver_server_core::JobStatus::Failed { .. }
            )
        };
        // Queue and history under one queue lock: history is replaced under
        // it, so a job moving between them is never missed.
        ids.extend(state.read_queue(|inner| {
            let history = state.history_rows();
            inner
                .jobs
                .iter()
                .filter(|row| finished(row.view(&inner.globals).status()))
                .map(|row| row.id.0)
                .chain(
                    history
                        .iter()
                        .filter(|info| finished(&info.status))
                        .map(|info| info.job_id.0),
                )
                .collect::<Vec<_>>()
        }));
        // The jobs listed above, in batches: a refused id never holds back the
        // rest, and a job that reaches history after the listing stays.
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?;
        delete_history_ids(handle, replay, ids, delete_files)
            .await
            .map_err(crate::observability::scheduler_error)?;
        first_history_page(ctx, db, handle).await
    }
    /// Update category and/or priority for one or more jobs.
    #[graphql(guard = "ControlGuard")]
    async fn update_jobs(
        &self,
        ctx: &Context<'_>,
        ids: Vec<u64>,
        category: Option<String>,
        priority: Option<String>,
    ) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let mut update = job_update(ctx, category.as_deref()).await?;
        if let Some(priority) = priority {
            let priority = QueuePriority::parse(&priority)
                .map_err(|unknown| graphql_error(RefusalCode::InvalidInput, unknown.to_string()))?;
            update.metadata_edits.push(priority_edit(priority));
        }
        for &id in &ids {
            handle
                .update_job(JobId(id), update.clone())
                .await
                .map_err(crate::observability::scheduler_error)?;
        }
        Ok(true)
    }
    /// Pause every job the target names, as one queue change. A job that is
    /// missing or refuses is listed in `refused` and holds back nothing.
    #[graphql(guard = "ControlGuard")]
    async fn pause_queue_items(
        &self,
        ctx: &Context<'_>,
        target: QueueBatchTarget,
    ) -> Result<QueueBatchResult> {
        run_batch(ctx, &target, QueueBatchOp::Pause).await
    }
    /// Resume every job the target names, as one queue change.
    #[graphql(guard = "ControlGuard")]
    async fn resume_queue_items(
        &self,
        ctx: &Context<'_>,
        target: QueueBatchTarget,
    ) -> Result<QueueBatchResult> {
        run_batch(ctx, &target, QueueBatchOp::Resume).await
    }
    /// Cancel and remove every job the target names, as one queue change.
    /// With `deleteTorrentFiles: false` the files of the torrents among them
    /// stay on disk; every other job is cancelled the same either way.
    #[graphql(guard = "ControlGuard")]
    async fn cancel_queue_items(
        &self,
        ctx: &Context<'_>,
        target: QueueBatchTarget,
        #[graphql(default = true)] delete_torrent_files: bool,
    ) -> Result<QueueBatchResult> {
        run_batch(
            ctx,
            &target,
            QueueBatchOp::Cancel {
                delete_torrent_files,
            },
        )
        .await
    }
    /// Move every job the target names into `category`; the empty string
    /// clears it.
    #[graphql(guard = "ControlGuard")]
    async fn set_queue_items_category(
        &self,
        ctx: &Context<'_>,
        target: QueueBatchTarget,
        category: String,
    ) -> Result<QueueBatchResult> {
        let update = job_update(ctx, Some(&category)).await?;
        run_batch(ctx, &target, QueueBatchOp::Update(update)).await
    }
    /// Give every job the target names `priority`.
    #[graphql(guard = "ControlGuard")]
    async fn set_queue_items_priority(
        &self,
        ctx: &Context<'_>,
        target: QueueBatchTarget,
        priority: QueuePriority,
    ) -> Result<QueueBatchResult> {
        let update = JobUpdate {
            metadata_edits: vec![priority_edit(priority)],
            ..JobUpdate::default()
        };
        run_batch(ctx, &target, QueueBatchOp::Update(update)).await
    }
    /// Set or clear a queued job's archive/unpack password. Passing null or
    /// an empty string removes the password (even one that came from the NZB
    /// itself); the override is durable across restarts. The password never
    /// appears in job attributes — only `hasPassword` reflects it.
    #[graphql(guard = "ControlGuard")]
    async fn set_job_password(
        &self,
        ctx: &Context<'_>,
        id: u64,
        password: Option<String>,
    ) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let password = password.filter(|value| !value.is_empty());
        let update = JobUpdate {
            password: match password {
                Some(password) => FieldUpdate::Set(password),
                None => FieldUpdate::Clear,
            },
            ..JobUpdate::default()
        };
        map_scheduler_result(handle.update_job(JobId(id), update).await)?;
        Ok(true)
    }
    /// Move a queue item within the manual queue order. The move breaks ties
    /// within a dispatch priority band; HIGH/NORMAL/LOW still dominates.
    /// `offset` is required when `kind` is OFFSET (negative moves toward the
    /// front).
    #[graphql(guard = "ControlGuard")]
    async fn reorder_queue_item(
        &self,
        ctx: &Context<'_>,
        id: u64,
        kind: QueueMoveKind,
        offset: Option<i64>,
    ) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let target = match kind {
            QueueMoveKind::Top => QueueMoveTarget::Top,
            QueueMoveKind::Bottom => QueueMoveTarget::Bottom,
            QueueMoveKind::Offset => QueueMoveTarget::Offset(offset.ok_or_else(|| {
                graphql_error(
                    RefusalCode::InvalidInput,
                    "offset is required when kind is OFFSET",
                )
            })?),
        };
        map_scheduler_result(handle.reorder_job(JobId(id), target).await)?;
        Ok(true)
    }
    /// Pause every job of a class, as one hold, its jobs' own pauses and
    /// resumes standing under it. With `resumeAfterSecs`, the class resumes
    /// on its own after that many seconds (1 to 30 days). A class with no
    /// hold of its own is refused.
    #[graphql(guard = "ControlGuard")]
    async fn pause_class(
        &self,
        ctx: &Context<'_>,
        class: ProtocolGql,
        resume_after_secs: Option<u64>,
    ) -> Result<bool> {
        let class = held_class(class)?;
        let resume_at = resume_after_secs.map(resume_deadline).transpose()?;
        let scheduled_resume = ctx.data::<ScheduledResumeCoordinator>()?;
        map_scheduled_resume_result(match resume_at {
            None => scheduled_resume.pause_class(class).await,
            Some(at) => scheduled_resume.pause_class_until(class, at).await,
        })?;
        Ok(true)
    }

    /// Lift the operator's pause of every job of a class, and its timer.
    #[graphql(guard = "ControlGuard")]
    async fn resume_class(&self, ctx: &Context<'_>, class: ProtocolGql) -> Result<bool> {
        let class = held_class(class)?;
        map_scheduled_resume_result(
            ctx.data::<ScheduledResumeCoordinator>()?
                .resume_class(class)
                .await,
        )?;
        Ok(true)
    }

    /// Pause all download dispatch globally. With `resumeAfterSecs`, downloads
    /// resume on their own after that many seconds (1 to 30 days).
    #[graphql(guard = "ControlGuard")]
    async fn pause_all(&self, ctx: &Context<'_>, resume_after_secs: Option<u64>) -> Result<bool> {
        let resume_at = resume_after_secs.map(resume_deadline).transpose()?;
        let scheduled_resume = ctx.data::<ScheduledResumeCoordinator>()?;
        map_scheduled_resume_result(match resume_at {
            None => scheduled_resume.pause_all().await,
            Some(at) => scheduled_resume.pause_until(at).await,
        })?;
        Ok(true)
    }
    /// Resume all download dispatch globally.
    #[graphql(guard = "ControlGuard")]
    async fn resume_all(&self, ctx: &Context<'_>) -> Result<bool> {
        let scheduled_resume = ctx.data::<ScheduledResumeCoordinator>()?;
        map_scheduled_resume_result(scheduled_resume.resume_all().await)?;
        Ok(true)
    }
    /// Set the global download speed limit in bytes/sec. 0 means unlimited.
    #[graphql(guard = "ControlGuard", deprecation = "Use setBandwidth.")]
    async fn set_speed_limit(&self, ctx: &Context<'_>, bytes_per_sec: u64) -> Result<bool> {
        save_legacy_download_limit(ctx, bytes_per_sec).await?;
        Ok(true)
    }
    /// Pause one queue item and return its updated facade state.
    #[graphql(guard = "ControlGuard")]
    async fn pause_queue_item(&self, ctx: &Context<'_>, id: u64) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        map_scheduler_result(handle.pause_job(JobId(id)).await)?;
        let item = handle
            .get_job(JobId(id))
            .ok()
            .map(|info| queue_item_from_job(&info));
        Ok(QueueCommandResult {
            success: true,
            message: None,
            item,
            global_state: None,
        })
    }
    /// Resume one queue item and return its updated facade state.
    #[graphql(guard = "ControlGuard")]
    async fn resume_queue_item(&self, ctx: &Context<'_>, id: u64) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        map_scheduler_result(handle.resume_job(JobId(id)).await)?;
        let item = handle
            .get_job(JobId(id))
            .ok()
            .map(|info| queue_item_from_job(&info));
        Ok(QueueCommandResult {
            success: true,
            message: None,
            item,
            global_state: None,
        })
    }
    /// Cancel one queue item.
    #[graphql(guard = "ControlGuard")]
    async fn cancel_queue_item(&self, ctx: &Context<'_>, id: u64) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?.clone();
        // Capture the pre-cancel item so the compatibility ITEM_REMOVED event
        // lands after any final pipeline-driven state changes emitted by cancel_job.
        let previous_item = handle
            .get_job(JobId(id))
            .ok()
            .map(|info| queue_item_from_job(&info));
        map_scheduler_result(handle.cancel_job(JobId(id)).await)?;
        replay
            .append(PersistedQueueEvent {
                occurred_at_ms: chrono::Utc::now().timestamp_millis(),
                kind: QueueEventKind::ItemRemoved,
                item_id: Some(id),
                item: previous_item.clone(),
                state: None,
                previous_state: previous_item.as_ref().map(|item| item.state),
                attention: previous_item
                    .as_ref()
                    .and_then(|item| item.attention.clone()),
                global_state: None,
            })
            .await;
        Ok(QueueCommandResult {
            success: true,
            message: Some("item cancelled".to_string()),
            item: None,
            global_state: None,
        })
    }
    /// Reprocess a failed queue item.
    #[graphql(guard = "ControlGuard")]
    async fn reprocess_queue_item(
        &self,
        ctx: &Context<'_>,
        id: u64,
        password: Option<String>,
    ) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        map_scheduler_result(
            handle
                .reprocess_job_with_password(JobId(id), password)
                .await,
        )?;
        let item = handle
            .get_job(JobId(id))
            .ok()
            .map(|info| queue_item_from_job(&info));
        Ok(QueueCommandResult {
            success: true,
            message: None,
            item,
            global_state: None,
        })
    }
    /// Re-download a failed queue item under the same job ID.
    #[graphql(guard = "ControlGuard")]
    async fn redownload_queue_item(
        &self,
        ctx: &Context<'_>,
        id: u64,
        password: Option<String>,
    ) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        map_scheduler_result(
            handle
                .redownload_job_with_password(JobId(id), password)
                .await,
        )?;
        let item = handle
            .get_job(JobId(id))
            .ok()
            .map(|info| queue_item_from_job(&info));
        Ok(QueueCommandResult {
            success: true,
            message: None,
            item,
            global_state: None,
        })
    }
    /// Remove history items by ID. Integration (control) scope may also delete completed output with `deleteFiles: true`.
    #[graphql(guard = "ControlGuard")]
    async fn remove_history_items(
        &self,
        ctx: &Context<'_>,
        ids: Vec<u64>,
        #[graphql(default = false)] delete_files: bool,
    ) -> Result<HistoryCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?;
        map_scheduler_result(
            delete_history_ids(handle, replay, ids.iter().copied(), delete_files).await,
        )?;
        Ok(HistoryCommandResult {
            success: true,
            removed_ids: ids,
        })
    }
    /// Pause the queue globally.
    #[graphql(guard = "ControlGuard")]
    async fn pause_queue(&self, ctx: &Context<'_>) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let config = ctx.data::<SharedConfig>()?;
        let scheduled_resume = ctx.data::<ScheduledResumeCoordinator>()?;
        map_scheduled_resume_result(scheduled_resume.pause_all().await)?;
        let cfg = config.read().await;
        Ok(QueueCommandResult {
            success: true,
            message: None,
            item: None,
            global_state: Some(global_queue_state(
                &handle.state().holds(),
                &handle.get_download_block(),
                cfg.bandwidth.download_bps,
            )),
        })
    }
    /// Resume the queue globally.
    #[graphql(guard = "ControlGuard")]
    async fn resume_queue(&self, ctx: &Context<'_>) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let config = ctx.data::<SharedConfig>()?;
        let scheduled_resume = ctx.data::<ScheduledResumeCoordinator>()?;
        map_scheduled_resume_result(scheduled_resume.resume_all().await)?;
        let cfg = config.read().await;
        Ok(QueueCommandResult {
            success: true,
            message: None,
            item: None,
            global_state: Some(global_queue_state(
                &handle.state().holds(),
                &handle.get_download_block(),
                cfg.bandwidth.download_bps,
            )),
        })
    }
    /// Set the queue speed limit in bytes/sec. 0 means unlimited.
    #[graphql(guard = "ControlGuard", deprecation = "Use setBandwidth.")]
    async fn set_queue_speed_limit(
        &self,
        ctx: &Context<'_>,
        bytes_per_sec: u64,
    ) -> Result<QueueCommandResult> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let bandwidth = save_legacy_download_limit(ctx, bytes_per_sec).await?;
        Ok(QueueCommandResult {
            success: true,
            message: None,
            item: None,
            global_state: Some(global_queue_state(
                &handle.state().holds(),
                &handle.get_download_block(),
                bandwidth.download_bps,
            )),
        })
    }
}

fn scheduler_graphql_error(error: SchedulerError) -> graphql_turbo::Error {
    match error {
        SchedulerError::JobNotFound(job_id) => {
            graphql_error(RefusalCode::NotFound, format!("job {job_id} not found"))
        }
        SchedulerError::JobExists(job_id) => graphql_error(
            RefusalCode::Conflict,
            format!("job {job_id} already exists"),
        ),
        SchedulerError::Conflict(cause) => graphql_error(RefusalCode::Conflict, cause.to_string()),
        SchedulerError::FilesUnsettled(why) => {
            graphql_error(RefusalCode::Conflict, why.to_string())
        }
        SchedulerError::SemanticSuperseded => graphql_error(
            RefusalCode::Parked,
            "semantic candidate was superseded before materialization",
        ),
        SchedulerError::InvalidInput(fault) => {
            graphql_error(RefusalCode::InvalidInput, fault.to_string())
        }
        SchedulerError::Internal(fault) => graphql_error(RefusalCode::Internal, fault.to_string()),
        SchedulerError::ChannelClosed => graphql_error(RefusalCode::Internal, "channel closed"),
        SchedulerError::Assembly(error) => {
            graphql_error(RefusalCode::Internal, format!("assembly error: {error}"))
        }
        SchedulerError::State(weaver_server_core::StateError::Refused(refusal)) => {
            crate::observability::reasoned_refusal_error(refusal)
        }
        SchedulerError::State(error) => graphql_error(
            crate::observability::state_code(&error),
            format!("state error: {error}"),
        ),
        SchedulerError::Io(error) => {
            graphql_error(RefusalCode::Internal, format!("i/o error: {error}"))
        }
    }
}

// Deletes `ids` from history through the pipeline, one command per
// `HISTORY_DELETE_BATCH_SIZE` ids, and announces every id whose record is
// gone. A refusal never holds back the other ids, and an id whose record was
// deleted is announced as removed even when its cleanup then failed or
// another id was refused, so no client keeps a row the server has already
// deleted. The first refusal or cleanup failure, once every batch has run,
// is the result.
async fn delete_history_ids(
    handle: &SchedulerHandle,
    replay: &crate::jobs::replay::QueueEventReplay,
    ids: impl IntoIterator<Item = u64>,
    delete_files: bool,
) -> std::result::Result<(), SchedulerError> {
    let ids = ids
        .into_iter()
        .map(JobId)
        .collect::<std::collections::BTreeSet<_>>();
    let ids = ids.into_iter().collect::<Vec<_>>();
    let mut deleted = Vec::new();
    let mut first_failure = None;
    for batch in ids.chunks(weaver_server_core::HISTORY_DELETE_BATCH_SIZE) {
        match handle
            .delete_history_batch(batch.iter().copied().collect(), delete_files)
            .await
        {
            Ok(outcome) => {
                deleted.extend(outcome.deleted.keys().map(|job_id| job_id.0));
                let failures = outcome.refused.into_values().chain(
                    outcome
                        .deleted
                        .into_values()
                        .filter_map(|cleanup| cleanup.err()),
                );
                for failure in failures {
                    first_failure.get_or_insert(failure);
                }
            }
            // The pipeline is gone: no later batch can run either.
            Err(error) => {
                first_failure.get_or_insert(error);
                break;
            }
        }
    }
    for id in deleted {
        replay
            .append(PersistedQueueEvent {
                occurred_at_ms: chrono::Utc::now().timestamp_millis(),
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
    first_failure.map_or(Ok(()), Err)
}

// The edit a category and/or priority change makes to a job. The category
// resolves as a submission's does; the empty string clears it.
async fn job_update(ctx: &Context<'_>, category: Option<&str>) -> Result<JobUpdate> {
    let mut update = JobUpdate::default();
    if let Some(category) = category {
        let resolved = weaver_server_core::ingest::resolve_submission_category(
            ctx.data::<SharedConfig>()?,
            Some(category),
        )
        .await
        .map_err(|error| graphql_error(RefusalCode::InvalidInput, error.to_string()))?;
        update.category = resolved.map_or(FieldUpdate::Clear, FieldUpdate::Set);
    }
    Ok(update)
}

fn priority_edit(priority: QueuePriority) -> (String, Option<String>) {
    (
        PRIORITY_ATTRIBUTE_KEY.to_string(),
        Some(priority.as_str().to_string()),
    )
}

async fn run_batch(
    ctx: &Context<'_>,
    target: &QueueBatchTarget,
    op: QueueBatchOp,
) -> Result<QueueBatchResult> {
    let handle = ctx.data::<SchedulerHandle>()?;
    let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
    let tag = target
        .selection
        .as_ref()
        .and_then(|selection| selection.tag.as_deref());
    let tags = crate::tags::tags_for(ctx.data::<Database>()?, tag).await?;
    let ids = crate::jobs::batch::resolve_target(state, target, tags.as_deref())?;
    Ok(batch_result(
        crate::jobs::batch::apply(handle, ids, op).await,
    ))
}

fn map_scheduler_result<T>(result: std::result::Result<T, SchedulerError>) -> Result<T> {
    result.map_err(scheduler_graphql_error)
}

// When a pause of `secs` lifts, in epoch seconds; 1 second to 30 days.
fn resume_deadline(secs: u64) -> Result<u64> {
    if !(1..=MAX_RESUME_AFTER_SECS).contains(&secs) {
        return Err(graphql_error(
            RefusalCode::InvalidInput,
            "resumeAfterSecs must be between 1 and 2592000",
        ));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    Ok(now + secs)
}

fn map_scheduled_resume_result<T>(
    result: std::result::Result<T, ScheduledResumeError>,
) -> Result<T> {
    result.map_err(|error| graphql_error(RefusalCode::SchedulerError, error.to_string()))
}

fn caller_identity(ctx: &Context<'_>) -> Result<CallerIdentity> {
    ctx.data::<CallerIdentity>()
        .cloned()
        .map_err(|_| graphql_error(RefusalCode::Internal, "missing caller identity"))
}

// Refuse a magnet link past the text bound as invalid input, as every
// intake does, before `classify` would take it for a document.
fn magnet_within_bound(bytes: &[u8]) -> Result<()> {
    if weaver_server_core::ingest::classify::oversized_magnet(bytes) {
        return Err(graphql_error(
            RefusalCode::InvalidInput,
            weaver_server_core::ingest::classify::magnet_too_long(),
        ));
    }
    Ok(())
}

// Whether a staged NZB is kept unparsed until submit, because a scan script
// chooses what it becomes.
async fn scan_before_parse(ctx: &Context<'_>) -> Result<bool> {
    let db = ctx.data::<Database>()?.clone();
    let refused = spawn_blocking_with(
        move || {
            let settings = db.post_processing_settings()?;
            Ok::<_, weaver_server_core::StateError>(
                weaver_server_core::post_processing::offer::launch_refusal(&db, &settings),
            )
        },
        state_error,
    )
    .await?;
    if refused.is_some() {
        return Ok(false);
    }
    let listing = crate::post_processing::query::read_scripts(
        ctx,
        weaver_server_core::post_processing::listing::list_scripts,
    )
    .await?
    .map_err(|error| {
        state_error(weaver_server_core::StateError::Database(
            weaver_server_core::persistence::StoreFault::Scripts(Box::new(error)),
        ))
    })?;
    Ok(listing.scripts.iter().any(|script| {
        script
            .manifest
            .kinds()
            .contains(&weaver_server_core::post_processing::model::ScriptKind::Scan)
    }))
}

// Stages each NZB a zip, tar or 7z upload holds on its own, read under the
// watch folder's archive bounds. A member that cannot be staged, and a
// problem reading the archive, are rows of their own.
async fn stage_nzb_archive(
    manager: &StagedUploadManager,
    owner: CallerIdentity,
    archive_name: String,
    upload: UploadValue,
    scan_before_parse: bool,
) -> StagedNzbUploadResult {
    let read_name = archive_name.clone();
    let content = upload.content;
    let read = tokio::task::spawn_blocking(move || {
        read_nzbs_from_archive(&read_name, std::io::Cursor::new(content))
    })
    .await;
    let output = match read {
        Ok(Ok(output)) => output,
        Ok(Err(ArchiveReadError::Permanent(fault))) => {
            return rejected_stage_upload_result(Some(archive_name), fault.to_string());
        }
        Ok(Err(ArchiveReadError::Transient(fault))) => {
            return rejected_stage_upload_result(Some(archive_name), fault.to_string());
        }
        Err(error) => {
            return rejected_stage_upload_result(
                Some(archive_name),
                format!("archive read failed: {error}"),
            );
        }
    };
    let mut members = Vec::with_capacity(output.nzbs.len() + output.permanent_errors.len());
    for nzb in output.nzbs {
        let member = UploadValue {
            filename: nzb.filename.clone(),
            content_type: None,
            content: nzb.bytes.into(),
        };
        members.push(
            match manager
                .stage_upload(owner.clone(), member, None, scan_before_parse)
                .await
            {
                Ok(staged) => StagedNzbUploadResult {
                    kind: SubmissionKind::Nzb,
                    accepted: true,
                    staged_upload_id: Some(staged.staged_upload_id),
                    filename: Some(staged.filename),
                    display_name: Some(staged.display_name),
                    total_files: staged.total_files,
                    total_bytes: staged.total_bytes,
                    error: None,
                    members: Vec::new(),
                },
                Err(error) => rejected_stage_upload_result(Some(nzb.filename), error.to_string()),
            },
        );
    }
    members.extend(output.permanent_errors.into_iter().map(|reason| {
        rejected_stage_upload_result(Some(archive_name.clone()), reason.to_string())
    }));
    StagedNzbUploadResult {
        kind: SubmissionKind::Nzb,
        accepted: members.iter().any(|member| member.accepted),
        staged_upload_id: None,
        filename: Some(archive_name.clone()),
        display_name: Some(archive_name),
        total_files: None,
        total_bytes: None,
        error: None,
        members,
    }
}

fn rejected_stage_upload_result(filename: Option<String>, error: String) -> StagedNzbUploadResult {
    StagedNzbUploadResult {
        kind: SubmissionKind::Nzb,
        accepted: false,
        staged_upload_id: None,
        filename,
        display_name: None,
        total_files: None,
        total_bytes: None,
        error: Some(error),
        members: Vec::new(),
    }
}

fn caller_idempotency_scope(caller: &CallerIdentity) -> String {
    match caller {
        CallerIdentity::Local(value) => format!("graphql:local:{}", hex::encode(value)),
        CallerIdentity::Jwt(value) => format!("graphql:jwt:{}", hex::encode(value)),
        CallerIdentity::ApiKey(value) => format!("graphql:api-key:{}", hex::encode(value)),
        CallerIdentity::ScriptRun(run_id) => format!("graphql:script-run:{run_id}"),
        CallerIdentity::OauthGrant(grant_id) => format!("graphql:oauth-grant:{grant_id}"),
        CallerIdentity::Device => "graphql:device".to_owned(),
        CallerIdentity::PairedDevice(id) => format!("graphql:paired-device:{id}"),
    }
}

async fn materialize_claim_for_api(
    db: &Database,
    handle: &SchedulerHandle,
    trigger_job_id: JobId,
) -> Result<SemanticPromotionResult> {
    let db_for_claim = db.clone();
    let claim = spawn_blocking_with(
        move || db_for_claim.claim_semantic_promotion(trigger_job_id),
        state_error,
    )
    .await?;
    let Some(claim) = claim else {
        return Ok(SemanticPromotionResult {
            accepted: false,
            job_id: None,
            message: Some("no eligible parked semantic candidate".to_string()),
        });
    };
    match materialize_semantic_promotion(db, handle, claim).await {
        Ok(job_id) => Ok(SemanticPromotionResult {
            accepted: true,
            job_id: Some(job_id.0),
            message: None,
        }),
        Err(error) => Ok(SemanticPromotionResult {
            accepted: false,
            job_id: None,
            message: Some(error.to_string()),
        }),
    }
}

fn graphql_submission_options(
    caller: &CallerIdentity,
    client_request_id: Option<&str>,
    idempotency_key: Option<&str>,
    force: Option<bool>,
    dupe_key: Option<&str>,
    dupe_score: Option<i64>,
    dupe_mode: Option<DuplicateModeGql>,
) -> SubmissionOptions {
    let key = idempotency_key
        .or(client_request_id)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .and_then(|key| CallerScopedIdempotency::new(caller_idempotency_scope(caller), key));

    SubmissionOptions {
        duplicate_mode: if force.unwrap_or(false) {
            DuplicateMode::Force
        } else {
            dupe_mode.map(Into::into).unwrap_or(DuplicateMode::Enforce)
        },
        semantic_duplicate: dupe_key
            .and_then(|key| SemanticDuplicate::from_source(key, dupe_score.unwrap_or_default())),
        origin: SubmissionOrigin::Api,
        idempotency: key,
        ..SubmissionOptions::default()
    }
}

fn submission_status(outcome: &SubmissionDuplicateOutcome) -> SubmissionStatus {
    match outcome {
        SubmissionDuplicateOutcome::IdempotentReplay => SubmissionStatus::IdempotentReplay,
        SubmissionDuplicateOutcome::Parked { .. } => SubmissionStatus::Parked,
        SubmissionDuplicateOutcome::Accepted { decision, .. } if decision.force_bypassed => {
            SubmissionStatus::ForceAccepted
        }
        SubmissionDuplicateOutcome::Accepted { decision, .. } => match decision.action {
            DuplicateAction::Accept => SubmissionStatus::Accepted,
            DuplicateAction::Warn => SubmissionStatus::Warned,
            DuplicateAction::Pause => SubmissionStatus::Paused,
            DuplicateAction::Block => SubmissionStatus::Blocked,
        },
    }
}

async fn submission_result_from_submitted(
    handle: &SchedulerHandle,
    client_request_id: Option<String>,
    submitted: &SubmittedJob,
) -> SubmissionResult {
    let status = submission_status(&submitted.duplicate_outcome);
    let item = match submitted.duplicate_outcome {
        SubmissionDuplicateOutcome::IdempotentReplay => handle
            .get_job(submitted.job_id)
            .ok()
            .map(|info| queue_item_from_job(&info)),
        SubmissionDuplicateOutcome::Accepted { .. } => {
            Some(submission_result_item(handle, submitted).await)
        }
        SubmissionDuplicateOutcome::Parked { .. } => None,
    };
    let duplicate_decision = match &submitted.duplicate_outcome {
        SubmissionDuplicateOutcome::Accepted { decision, .. }
        | SubmissionDuplicateOutcome::Parked { decision, .. } => {
            Some(DuplicateDecisionInfo::from(decision))
        }
        SubmissionDuplicateOutcome::IdempotentReplay => None,
    };
    let semantic_duplicate = match &submitted.duplicate_outcome {
        SubmissionDuplicateOutcome::Accepted {
            semantic: Some(semantic),
            ..
        }
        | SubmissionDuplicateOutcome::Parked { semantic, .. } => {
            Some(SemanticDuplicateAdmissionInfo::from(semantic))
        }
        SubmissionDuplicateOutcome::Accepted { semantic: None, .. }
        | SubmissionDuplicateOutcome::IdempotentReplay => None,
    };

    SubmissionResult {
        accepted: !matches!(status, SubmissionStatus::IdempotentReplay),
        status,
        job_id: Some(submitted.job_id.0),
        client_request_id,
        item,
        duplicate_decision,
        semantic_duplicate,
        error_code: None,
        message: matches!(status, SubmissionStatus::Parked)
            .then(|| "semantic duplicate candidate parked".to_string()),
    }
}

fn submission_result_from_error(
    client_request_id: Option<String>,
    error: SubmitNzbError,
) -> std::result::Result<SubmissionResult, SubmitNzbError> {
    match error {
        SubmitNzbError::DuplicateBlocked { decision } => Ok(SubmissionResult {
            accepted: false,
            status: SubmissionStatus::Blocked,
            job_id: None,
            client_request_id,
            item: None,
            duplicate_decision: Some(DuplicateDecisionInfo::from(&decision)),
            semantic_duplicate: None,
            error_code: Some(RefusalWord(RefusalCode::DuplicateBlocked)),
            message: Some("duplicate submission blocked".to_string()),
        }),
        SubmitNzbError::IdempotencyConflict { job_id } => Ok(SubmissionResult {
            accepted: false,
            status: SubmissionStatus::IdempotencyConflict,
            job_id: Some(job_id),
            client_request_id,
            item: None,
            duplicate_decision: None,
            semantic_duplicate: None,
            error_code: Some(RefusalWord(RefusalCode::IdempotencyConflict)),
            message: Some(format!("idempotency key is already bound to job {job_id}")),
        }),
        other => Err(other),
    }
}

async fn submission_result_item(
    handle: &SchedulerHandle,
    submitted: &SubmittedJob,
) -> crate::jobs::types::QueueItem {
    if let Ok(info) = handle.get_job(submitted.job_id) {
        return queue_item_from_job(&info);
    }

    tokio::task::yield_now().await;
    if let Ok(info) = handle.get_job(submitted.job_id) {
        return queue_item_from_job(&info);
    }

    queue_item_from_submission(submitted)
}

async fn submit_from_facade_input(
    ctx: &Context<'_>,
    input: SubmitNzbInput,
) -> Result<SubmissionResult> {
    let caller = caller_identity(ctx)?;
    let source_url = input.url.clone();
    let mut supplied_password_candidates =
        weaver_server_core::ingest::integration_archive_password_candidates(
            input
                .password_candidates
                .iter()
                .flatten()
                .map(String::as_str),
        );
    let (nzb_bytes, upload, filename) = match (input.nzb_base64, input.url, input.nzb_upload) {
        (Some(b64), None, None) => {
            crate::jobs::staging::inline_nzb_base64_fits(b64.len())
                .map_err(crate::jobs::staging::upload_refusal)?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(&b64)
                .map_err(|e| {
                    graphql_error(RefusalCode::InvalidInput, format!("invalid base64: {e}"))
                })?;
            (Some(bytes), None, input.filename)
        }
        (None, Some(url), None) => {
            let fetched = fetch_url(ctx, &url, input.category.as_deref()).await?;
            supplied_password_candidates.extend(
                weaver_server_core::ingest::header_archive_password_candidates(
                    fetched.header_passwords.iter().map(String::as_str),
                ),
            );
            (
                Some(fetched.bytes),
                None,
                input.filename.or(fetched.filename),
            )
        }
        (None, None, Some(upload)) => {
            let upload = upload.value(ctx).map_err(|e| {
                graphql_error(RefusalCode::InvalidInput, format!("invalid upload: {e}"))
            })?;
            let upload_filename =
                (!upload.filename.trim().is_empty()).then_some(upload.filename.clone());
            (None, Some(upload), input.filename.or(upload_filename))
        }
        _ => {
            return Err(graphql_error(
                RefusalCode::InvalidInput,
                "submitNzb requires exactly one of url, nzbBase64, or nzbUpload",
            ));
        }
    };

    let client_request_id = input.client_request_id.clone();
    let mut options = graphql_submission_options(
        &caller,
        client_request_id.as_deref(),
        input.idempotency_key.as_deref(),
        input.force,
        input.dupe_key.as_deref(),
        input.dupe_score,
        input.dupe_mode,
    );
    options.supplied_password_candidates = supplied_password_candidates;
    options.tags = input.tags;
    let mut metadata = submit_metadata(input.attributes, input.client_request_id.clone())
        .map_err(submit_metadata_refusal)?;
    if let Some(existing_dir) = resolve_existing_dir(ctx, input.existing_dir.as_deref()).await? {
        metadata.push((
            weaver_server_core::history::attributes::EXISTING_DIR_ATTRIBUTE_KEY.to_string(),
            existing_dir,
        ));
    }
    let source = match (nzb_bytes, upload) {
        (_, Some(upload)) => NzbSource::Upload(upload),
        (bytes, None) => NzbSource::Bytes(bytes.expect("nzb bytes should be present")),
    };
    submit_nzb_source(
        ctx,
        NzbSubmission {
            source,
            filename,
            source_url,
            password: input.password,
            category: input.category,
            metadata,
            options,
            client_request_id,
        },
    )
    .await
}

// Resolve `existing_dir` off the async runtime, check the resolved path
// against caller scope (Admin/Local may name any absolute path with no `..`;
// Control keys are restricted to under the configured complete/category
// folders), and return the canonical path to store on the job.
async fn resolve_existing_dir(ctx: &Context<'_>, raw: Option<&str>) -> Result<Option<String>> {
    let Some(trimmed) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let path = std::path::PathBuf::from(trimmed);
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return Err(graphql_error(
            RefusalCode::InvalidInput,
            "existingDir must be an absolute path with no '..'",
        ));
    }
    let caller = *ctx.data::<weaver_server_core::auth::CallerScope>()?;
    let (complete_dir, categories) = {
        let config = ctx.data::<SharedConfig>()?.read().await;
        (
            std::path::PathBuf::from(config.complete_dir()),
            config.categories.clone(),
        )
    };
    let (resolved, resolved_complete, resolved_categories) =
        tokio::task::spawn_blocking(move || {
            let canonical = crate::posting::canonical(&path)
                .ok()
                .filter(|path| crate::posting::is_folder(path))?;
            let (resolved_complete, resolved_categories) =
                crate::posting::canonical_folders(complete_dir, categories);
            Some((canonical, resolved_complete, resolved_categories))
        })
        .await
        .map_err(|error| {
            graphql_error(
                RefusalCode::Internal,
                format!("existingDir check failed: {error}"),
            )
        })?
        .ok_or_else(|| {
            graphql_error(
                RefusalCode::InvalidInput,
                "existingDir does not exist or is not a directory",
            )
        })?;
    if !weaver_server_core::categories::model::may_place(
        caller,
        &resolved,
        &resolved_complete,
        &resolved_categories,
    ) {
        return Err(graphql_error(
            RefusalCode::Forbidden,
            "existingDir is outside the allowed download folders",
        ));
    }
    let resolved_str = resolved.to_str().ok_or_else(|| {
        graphql_error(
            RefusalCode::InvalidInput,
            "existingDir path must be valid UTF-8",
        )
    })?;
    Ok(Some(resolved_str.to_owned()))
}

// An NZB to submit: its bytes in hand, or an upload parsed as it is read.
enum NzbSource {
    Bytes(Vec<u8>),
    Upload(UploadValue),
}

struct NzbSubmission {
    source: NzbSource,
    filename: Option<String>,
    source_url: Option<String>,
    password: Option<String>,
    category: Option<String>,
    metadata: Vec<(String, String)>,
    options: SubmissionOptions,
    client_request_id: Option<String>,
}

async fn submit_nzb_source(ctx: &Context<'_>, nzb: NzbSubmission) -> Result<SubmissionResult> {
    let handle = ctx.data::<SchedulerHandle>()?;
    let db = ctx.data::<Database>()?;
    let config = ctx.data::<SharedConfig>()?;
    let NzbSubmission {
        source,
        filename,
        source_url,
        password,
        category,
        mut metadata,
        options,
        client_request_id,
    } = nzb;
    if let Some(url) = &source_url {
        metadata.push((
            weaver_server_core::post_processing::scan::SOURCE_URL_KEY.into(),
            url.clone(),
        ));
    }

    let submitted = match source {
        NzbSource::Upload(upload) => {
            submit_uploaded_nzb(
                db,
                handle,
                config,
                upload,
                filename,
                password,
                category.clone(),
                metadata,
                options,
            )
            .await
        }
        NzbSource::Bytes(bytes) => {
            submit_nzb_bytes_with_options(
                db,
                handle,
                config,
                &bytes,
                filename,
                password,
                category.clone(),
                metadata,
                options,
            )
            .await
        }
    };
    // The URL outcome is known only once its NZB has been accepted or refused.
    if let Some(url) = source_url {
        let status = if submitted.is_ok() {
            UrlStatus::Success
        } else {
            UrlStatus::ScanFailure
        };
        raise_url_completed(db, &url, category.as_deref(), status).await;
    }

    match submitted {
        Ok(submitted) => {
            Ok(submission_result_from_submitted(handle, client_request_id, &submitted).await)
        }
        Err(error) => submission_result_from_error(client_request_id, error)
            .map_err(crate::jobs::staging::upload_refusal),
    }
}

// Fetch a URL on the default outbound. A fetch that fails is the URL's outcome.
async fn fetch_url(ctx: &Context<'_>, url: &str, category: Option<&str>) -> Result<FetchedNzb> {
    let fetched = match ctx.data::<SchedulerHandle>()?.proxy_runtime() {
        Some(runtime) => fetch_nzb_from_url(&runtime, url).await,
        None => Err(weaver_server_core::ingest::NzbFetchFault::NoRoute.into()),
    };
    if fetched.is_err() {
        raise_url_completed(ctx.data::<Database>()?, url, category, UrlStatus::Failure).await;
    }
    fetched.map_err(|e| graphql_error(RefusalCode::InvalidInput, e.to_string()))
}

// Why the address a submission gave was not asked, or one it redirected to,
// given under `reason`.
crate::wire_word::wire_words! {
    SubmitAddressReason {
        I2pHostOffI2p => "I2P_HOST_OFF_I2P",
        OtherHostOnI2p => "OTHER_HOST_ON_I2P",
        HttpsOnI2p => "HTTPS_ON_I2P",
    }
}

impl From<I2pAddressFault> for SubmitAddressReason {
    fn from(fault: I2pAddressFault) -> Self {
        match fault {
            I2pAddressFault::HostOffI2p => Self::I2pHostOffI2p,
            I2pAddressFault::OtherHostOnI2p => Self::OtherHostOnI2p,
            I2pAddressFault::HttpsOnI2p => Self::HttpsOnI2p,
        }
    }
}

// Fetch what `url`, an I2P address, holds, as the torrent service fetches a
// torrent added by its URL. A fetch that fails is the URL's outcome.
async fn fetch_i2p_torrent(
    ctx: &Context<'_>,
    url: &reqwest::Url,
    category: Option<&str>,
) -> Result<FetchedNzb> {
    let torrents = crate::torrents::service(ctx)?;
    let runtime = crate::proxies::runtime(ctx)?;
    match torrents.fetch_url(&runtime, category, url, None).await {
        Ok(bytes) => Ok(FetchedNzb {
            bytes,
            filename: None,
            header_passwords: Vec::new(),
        }),
        Err(error) => {
            let db = ctx.data::<Database>()?;
            raise_url_completed(db, url.as_str(), category, UrlStatus::Failure).await;
            let refused = graphql_error(RefusalCode::InvalidInput, error.to_string());
            Err(match error.address_fault() {
                Some(fault) => refused.extend_with(|_, extensions| {
                    extensions.set("reason", SubmitAddressReason::from(fault));
                }),
                None => refused,
            })
        }
    }
}

// A submission another class takes goes to it, with its refusal in its own
// words.
async fn add_to_class(ctx: &Context<'_>, submission: Submission) -> Result<SubmissionResult> {
    let Some(protocol) = submission.kind.protocol() else {
        return Err(graphql_error(
            RefusalCode::InvalidInput,
            "nothing takes this submission",
        ));
    };
    let handle = ctx.data::<SchedulerHandle>()?;
    let added = match handle.state().classes().route(&submission.kind) {
        Ok(Route::Class(intake)) => intake.add(submission).await,
        Ok(Route::Pipeline) => {
            return Err(graphql_error(
                RefusalCode::InvalidInput,
                "the pipeline takes this submission, not a class",
            ));
        }
        Err(refusal) => Err(refusal),
    };
    let job_id = added.map_err(|refusal| add_refusal_error(protocol, refusal))?;
    Ok(SubmissionResult {
        accepted: true,
        status: SubmissionStatus::Accepted,
        job_id: Some(job_id.0),
        client_request_id: None,
        item: None,
        duplicate_decision: None,
        semantic_duplicate: None,
        error_code: None,
        message: None,
    })
}

// The class a pause of a whole class is over, refused when the class has no
// hold of its own.
fn held_class(class: ProtocolGql) -> Result<HeldClass> {
    let protocol = Protocol::from(class);
    HeldClass::of(protocol).ok_or_else(|| {
        graphql_error(
            RefusalCode::InvalidInput,
            format!("the {} class has no pause of its own", protocol.as_str()),
        )
    })
}

// Whether the registry hands a submission of `kind` to a class, not the
// pipeline: a refusal is the class's to give, in `add_to_class`.
fn goes_to_class(ctx: &Context<'_>, kind: &Kind) -> Result<bool> {
    Ok(!matches!(
        ctx.data::<SchedulerHandle>()?.state().classes().route(kind),
        Ok(Route::Pipeline)
    ))
}

/// The GraphQL error of an add a class refused: the one mapping of every
/// refusal to its code.
pub(crate) fn add_refusal_error(protocol: Protocol, refusal: AddRefusal) -> graphql_turbo::Error {
    let code = match refusal.reason {
        RefusalReason::Invalid => RefusalCode::InvalidInput,
        RefusalReason::Refused
        | RefusalReason::Removing
        | RefusalReason::FilesLeaving
        | RefusalReason::NoIntake => RefusalCode::Refused,
        RefusalReason::Duplicate(_) => RefusalCode::Duplicate,
        RefusalReason::NoNetwork => RefusalCode::NoNetwork,
        RefusalReason::State => RefusalCode::Internal,
        RefusalReason::Off | RefusalReason::Unavailable | RefusalReason::NotRunning => {
            RefusalCode::Disabled(protocol.names().disabled_code)
        }
    };
    graphql_error(code, refusal.text)
}

async fn raise_url_completed(db: &Database, url: &str, category: Option<&str>, status: UrlStatus) {
    if let Err(error) =
        weaver_server_core::post_processing::hooks::url_completed(db, url, category, status).await
    {
        tracing::warn!(%error, "could not raise URL script event");
    }
}

#[allow(clippy::too_many_arguments)]
async fn submit_uploaded_nzb(
    db: &Database,
    handle: &SchedulerHandle,
    config: &SharedConfig,
    upload: UploadValue,
    filename: Option<String>,
    password: Option<String>,
    category: Option<String>,
    metadata: Vec<(String, String)>,
    options: SubmissionOptions,
) -> Result<SubmittedJob, SubmitNzbError> {
    submit_uploaded_nzb_reader_with_options(
        db,
        handle,
        config,
        normalize_uploaded_nzb_reader(upload)?,
        filename,
        password,
        category,
        metadata,
        options,
    )
    .await
}

// The answer of the history delete mutations: the first page `historyItems`
// returns with no arguments, read through the same path, so it costs one
// page however large the history is.
async fn first_history_page(
    ctx: &Context<'_>,
    db: Database,
    handle: &SchedulerHandle,
) -> Result<Vec<HistoryItem>> {
    let live_jobs = crate::history::query::live_job_ids(handle);
    crate::history::query::load_history_items(ctx, db, live_jobs, None, None, 0).await
}

// The operator's speed limit is the saved global limit from now on: the queue
// state reads it from the configuration, and a reload restores it, so the edit
// lands in the settings as the settings screen's own edit would.
// Save a download limit sent the old way, where 0 is no limit, onto the
// global bandwidth row.
async fn save_legacy_download_limit(
    ctx: &Context<'_>,
    bytes_per_sec: u64,
) -> Result<weaver_server_core::proxies::Bandwidth> {
    let handle = ctx.data::<SchedulerHandle>()?;
    let config = ctx.data::<SharedConfig>()?;
    let db = ctx.data::<Database>()?;
    let download_bps = (bytes_per_sec != 0).then_some(bytes_per_sec);
    map_scheduler_result(handle.save_download_limit(db, config, download_bps).await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use weaver_server_core::JobHistoryRow;
    use weaver_server_core::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
    use weaver_server_core::history::queries::HistoryQueries;
    use weaver_server_core::settings::service::SettingsServiceQueries;
    use weaver_server_disk::store::Location;

    // A history row whose output directory is `output_dir`, a working
    // directory the pipeline owns.
    fn history_row(job_id: u64, output_dir: &std::path::Path) -> JobHistoryRow {
        JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: weaver_server_core::jobs::Protocol::Nzb,
            job_id,
            job_hash: None,
            name: format!("job-{job_id}"),
            status: weaver_server_core::jobs::model::HistoryStatus::Failed,
            failure_cause: None,
            error_message: None,
            total_bytes: 1,
            downloaded_bytes: 1,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: Some(output_dir.display().to_string()),
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        }
    }

    struct Rig {
        db: Database,
        handle: SchedulerHandle,
        intermediate_dir: std::path::PathBuf,
        _pipeline: weaver_server_core::Pipeline,
        _root: tempfile::TempDir,
    }

    // An idle pipeline whose Queue answers history deletes without a turn.
    async fn idle_rig() -> Rig {
        let db = Database::open_in_memory().unwrap();
        let root = tempfile::tempdir().unwrap();
        let intermediate_dir = root.path().join("intermediate");
        let mut settings = db.load_config().unwrap();
        settings.data_dir = root.path().display().to_string();
        settings.intermediate_dir = Some(intermediate_dir.display().to_string());
        settings.complete_dir = Some(root.path().join("complete").display().to_string());
        let config = Arc::new(tokio::sync::RwLock::new(settings));
        let (pipeline, handle, _) =
            weaver_server_core::pipeline::test_support::idle_pipeline(db.clone(), config).await;
        Rig {
            db,
            handle,
            intermediate_dir,
            _pipeline: pipeline,
            _root: root,
        }
    }

    // A history row for `job_id` whose working directory is on disk with its
    // marker, so the delete's cleanup has a directory to remove.
    async fn history_with_working_dir(rig: &Rig, job_id: u64) -> std::path::PathBuf {
        let output_dir = rig.intermediate_dir.join(format!("history-{job_id}"));
        tokio::fs::create_dir_all(&output_dir).await.unwrap();
        tokio::fs::write(
            weaver_server_core::jobs::working_dir::working_dir_marker_path(&Location::local(
                &output_dir,
            )),
            [],
        )
        .await
        .unwrap();
        rig.db
            .insert_job_history(&history_row(job_id, &output_dir))
            .unwrap();
        output_dir
    }

    // Makes `job_id`'s cleanup fail after its record is gone: a script still
    // running holds the cleanup at the script-stop barrier, and the directory
    // is handed to another job before the barrier lifts.
    async fn fail_cleanup_after_record_delete<T>(
        rig: &Rig,
        job_id: u64,
        output_dir: &std::path::Path,
        running: T,
    ) {
        let db = rig.db.clone();
        weaver_server_core::post_processing::events::wait_for_test_script_change(&db, || {
            db.get_job_history(job_id).unwrap().is_none()
        })
        .await;
        tokio::fs::write(
            weaver_server_core::jobs::working_dir::working_dir_marker_path(&Location::local(
                output_dir,
            )),
            format!("weaver-job-v1:{}:{}\n", 99_999, "0".repeat(64)),
        )
        .await
        .unwrap();
        drop(running);
    }

    async fn removed_ids(replay: &crate::jobs::replay::QueueEventReplay) -> Vec<u64> {
        replay
            .replay_after(None)
            .await
            .unwrap()
            .into_iter()
            .filter(|notification| notification.event.kind == QueueEventKind::ItemRemoved)
            .filter_map(|notification| notification.event.item_id)
            .collect()
    }

    #[tokio::test]
    async fn a_record_deleted_before_its_cleanup_failed_is_announced_and_its_error_returned() {
        let rig = idle_rig().await;
        // 31's record goes in the delete transaction and its directory then
        // fails to come off disk; 32 goes cleanly; 33 is live.
        let failing_dir = history_with_working_dir(&rig, 31).await;
        history_with_working_dir(&rig, 32).await;
        rig.handle
            .add_job(
                JobId(33),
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
        let running = weaver_server_core::post_processing::events::hold_test_event_run(
            &rig.db,
            31,
            "history-cleanup-barrier",
        );
        let replay = crate::jobs::replay::QueueEventReplay::new(8);

        let delete = {
            let handle = rig.handle.clone();
            let replay = replay.clone();
            tokio::spawn(
                async move { delete_history_ids(&handle, &replay, [31, 32, 33], false).await },
            )
        };
        fail_cleanup_after_record_delete(&rig, 31, &failing_dir, running).await;
        let result = delete.await.unwrap();

        assert_eq!(
            removed_ids(&replay).await,
            vec![31, 32],
            "every record that is gone is announced removed, whatever its cleanup did"
        );
        assert!(
            result.is_err(),
            "a refusal or a failed cleanup is still the caller's error"
        );
        assert!(rig.db.get_job_history(31).unwrap().is_none());
        assert!(rig.db.get_job_history(32).unwrap().is_none());
        assert!(failing_dir.exists());
    }

    #[tokio::test]
    async fn a_failed_history_cleanup_alone_is_the_callers_error() {
        let rig = idle_rig().await;
        let failing_dir = history_with_working_dir(&rig, 41).await;
        let running = weaver_server_core::post_processing::events::hold_test_event_run(
            &rig.db,
            41,
            "history-cleanup-barrier",
        );
        let replay = crate::jobs::replay::QueueEventReplay::new(8);

        let delete = {
            let handle = rig.handle.clone();
            let replay = replay.clone();
            tokio::spawn(async move { delete_history_ids(&handle, &replay, [41], false).await })
        };
        fail_cleanup_after_record_delete(&rig, 41, &failing_dir, running).await;
        let error = delete.await.unwrap().unwrap_err();

        assert!(error.to_string().contains("no longer belongs"), "{error}");
        assert_eq!(
            removed_ids(&replay).await,
            vec![41],
            "the record is gone, so the id is announced removed"
        );
        assert!(rig.db.get_job_history(41).unwrap().is_none());
        assert!(failing_dir.exists());
    }
}
