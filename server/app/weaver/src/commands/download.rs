// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io::Read;
use std::path::{Path, PathBuf};

use jiff::Timestamp;
use serde::Serialize;
use tokio::sync::broadcast;
use tracing::{error, info};

use crate::{shutdown, wiring};
use weaver_server_core::Database;
use weaver_server_core::date_text::{Fraction, UtcMark, rfc3339};
use weaver_server_core::events::model::PipelineEvent;
use weaver_server_core::ingest::{self, SubmissionOptions, SubmitNzbError};
use weaver_server_core::jobs::{DuplicateMode, JobFailure, JobId, JobStatus, SubmissionOrigin};
use weaver_server_core::settings::Config;
use weaver_server_core::{Pipeline, SchedulerError, SchedulerHandle};
use weaver_server_disk::store::{Cause, Disk, Location, OpenMode};

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    config: &mut Config,
    db: &Database,
    nzb_path: &Path,
    output: Option<&Path>,
    password: Option<&str>,
    report_path: Option<&Path>,
    report_ack_path: Option<&Path>,
    force: bool,
    data_dir: &Path,
    intermediate_dir: &Location,
    complete_dir: &Location,
) -> Result<(), Box<dyn std::error::Error>> {
    if report_ack_path.is_some() && report_path.is_none() {
        return Err("--report-ack requires --report".into());
    }
    let effective_intermediate_dir = output.map_or_else(
        || intermediate_dir.clone(),
        |named| {
            named
                .to_str()
                .map_or_else(|| Location::local(named), Location::from_text)
        },
    );

    let mut nzb_bytes = Vec::new();
    super::open(nzb_path)?.read_to_end(&mut nzb_bytes)?;
    info!(path = %nzb_path.display(), force, "starting standalone NZB submission");

    let (profile, late_classification) =
        weaver_server_core::runtime::detect_system_profile(&Location::local(data_dir)).await;
    let wiring::RuntimeContext { profile, backlog } = wiring::build_runtime_context(profile);

    // Build the NNTP client from capability values validated when servers were saved.
    let policy_db = db.clone();
    let policy_servers = config.servers.clone();
    let server_transfer_policy = std::sync::Arc::new(
        tokio::task::spawn_blocking(move || {
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                policy_db,
                &policy_servers,
            )
        })
        .await??,
    );
    let server_transfer_maintenance = server_transfer_policy.spawn_maintenance();
    let proxy_db = db.clone();
    let runtime_handle = tokio::runtime::Handle::current();
    let proxy_policy = std::sync::Arc::clone(&server_transfer_policy);
    let allowance = weaver_server_core::HardwareProfile::resolve(config.hardware_profile, &profile)
        .tuning(
            &profile,
            weaver_server_core::Reservations::webrtc(config.torrent.webrtc),
        )
        .i2p;
    let proxies = tokio::task::spawn_blocking(move || {
        weaver_server_core::proxies::ProxyRuntime::with_limits(
            proxy_db,
            runtime_handle,
            Some(proxy_policy),
            allowance,
        )
    })
    .await??;
    proxies.set_allow_private_network(
        weaver_server_core::security::RuntimeSecurityConfig::from_env()?.rss_allow_private_network,
    );
    let nntp = wiring::build_nntp_client(config, &profile, &server_transfer_policy, &proxies)?;
    let initial_holds = weaver_server_core::runtime::load_holds_from_db(db).await?;

    // Set up events and shared control-plane state.
    let (event_tx, _) = broadcast::channel::<PipelineEvent>(1024);
    let mut completion_rx = event_tx.subscribe();
    let metrics = weaver_server_core::PipelineMetrics::new();
    let shared_state = weaver_server_core::SharedPipelineState::new(metrics, vec![]);
    let handle = SchedulerHandle::new(event_tx.clone(), shared_state.clone());
    handle.set_server_transfer_policy(std::sync::Arc::clone(&server_transfer_policy));
    handle.set_proxy_runtime(proxies.clone());
    handle.set_nntp_pool(std::sync::Arc::clone(nntp.pool()));

    // Subscribe to events for progress logging.
    let mut event_rx = event_tx.subscribe();
    let log_task = tokio::spawn(async move {
        while let Ok(event) = event_rx.recv().await {
            match &event {
                PipelineEvent::JobCreated {
                    name,
                    total_files,
                    total_bytes,
                    ..
                } => {
                    info!(
                        name,
                        files = total_files,
                        bytes = total_bytes,
                        "job created"
                    );
                }
                PipelineEvent::FileComplete {
                    filename,
                    total_bytes,
                    ..
                } => {
                    info!(filename, bytes = total_bytes, "file complete");
                }
                PipelineEvent::JobCompleted { job_id, .. } => {
                    info!(job_id = job_id.0, "job completed");
                }
                PipelineEvent::JobFailed { job_id, failure } => {
                    error!(job_id = job_id.0, error = %failure, "job failed");
                }
                _ => {}
            }
        }
    });

    // Create and start the pipeline.
    let total_connections: usize = config
        .servers
        .iter()
        .map(|server| server.connections as usize)
        .sum();
    let standalone_config: weaver_server_core::settings::SharedConfig =
        std::sync::Arc::new(tokio::sync::RwLock::new(config.clone()));
    let submission_config = standalone_config.clone();
    let mut pipeline = Pipeline::new(
        event_tx,
        nntp,
        backlog.base_bytes,
        profile,
        data_dir.to_path_buf(),
        effective_intermediate_dir,
        complete_dir.clone(),
        total_connections,
        backlog.pending_writes_per_file,
        vec![],
        initial_holds,
        shared_state,
        db.clone(),
        standalone_config,
        weaver_server_core::runtime::StartupDiskGate::opened(),
        std::sync::Arc::new(weaver_server_core::operations::VolumeWriters::new()),
        std::sync::Arc::new(weaver_server_core::operations::VolumeBuffers::new()),
    )
    .await?;
    let _late_classification_task = wiring::settle_late_classification(
        late_classification,
        pipeline.storage_capacity(),
        handle.clone(),
        None,
    );

    // Start the pipeline BEFORE submitting the job; add_job awaits a reply
    // from the pipeline loop, so the loop must be running first.
    let mut pipeline_task = tokio::spawn(async move {
        pipeline.run().await;
    });

    let submitted = match ingest::submit_nzb_bytes_with_options(
        db,
        &handle,
        &submission_config,
        &nzb_bytes,
        nzb_path
            .file_name()
            .and_then(|value| value.to_str())
            .map(str::to_string),
        password.map(str::to_owned),
        None,
        vec![("source".to_string(), "cli".to_string())],
        SubmissionOptions {
            duplicate_mode: if force {
                DuplicateMode::Force
            } else {
                DuplicateMode::Enforce
            },
            origin: SubmissionOrigin::Cli,
            ..SubmissionOptions::default()
        },
    )
    .await
    {
        Ok(submitted) => {
            info!(
                job_id = submitted.job_id.0,
                job = %submitted.summary.name,
                files = submitted.summary.file_count,
                bytes = submitted.summary.total_bytes,
                "submitted standalone NZB job"
            );
            submitted
        }
        Err(error @ SubmitNzbError::DuplicateBlocked { .. })
        | Err(error @ SubmitNzbError::IdempotencyConflict { .. }) => {
            return Err(format!("submission rejected: {error}").into());
        }
        Err(error) => return Err(error.into()),
    };
    let queued_at = timestamp_now();
    let job_id = submitted.job_id;

    tokio::select! {
        terminal = wait_for_job_terminal(&mut completion_rx, &handle, job_id) => {
            let completed_at = timestamp_now();
            let report_result = match terminal {
                Ok(ended) => {
                    if let Some(report_path) = report_path {
                        match write_report(report_path, job_id, &queued_at, &completed_at, ended) {
                            Ok(()) => match report_ack_path {
                                Some(report_ack_path) => wait_for_report_ack(report_ack_path).await,
                                None => Ok(()),
                            },
                            Err(error) => Err(error),
                        }
                    } else {
                        Ok(())
                    }
                }
                Err(error) => Err(std::io::Error::other(error)),
            };
            proxies.stop_all().await;
    handle.shutdown().await.ok();
            if let Err(join_error) = pipeline_task.await {
                error!(error = %join_error, "pipeline task failed after terminal job status");
            }
            flush_writer_queue_on_exit(db).await;
            server_transfer_maintenance.abort();
            wiring::flush_server_transfer_usage(
                std::sync::Arc::clone(&server_transfer_policy),
                "download command terminal job status",
            )
            .await;
            log_task.abort();
            report_result?;
            Ok(())
        }
        _ = shutdown::wait_for_shutdown() => {
            info!("received shutdown signal, shutting down");
            proxies.stop_all().await;
    handle.shutdown().await.ok();
            if let Err(join_error) = pipeline_task.await {
                error!(error = %join_error, "pipeline task failed during shutdown");
            }
            flush_writer_queue_on_exit(db).await;
            server_transfer_maintenance.abort();
            wiring::flush_server_transfer_usage(
                std::sync::Arc::clone(&server_transfer_policy),
                "download command shutdown",
            )
            .await;
            log_task.abort();
            Ok(())
        }
        result = &mut pipeline_task => {
            proxies.stop_all().await;
            let error = shutdown::pipeline_exit_error(result);
            flush_writer_queue_on_exit(db).await;
            server_transfer_maintenance.abort();
            wiring::flush_server_transfer_usage(
                std::sync::Arc::clone(&server_transfer_policy),
                "download command pipeline exit",
            )
            .await;
            log_task.abort();
            Err(error.into())
        }
    }
}

// DownloadReport is deliberately small and machine-readable so one-shot
// callers can time the same queue-acceptance-to-completion boundary as API
// clients without starting Weaver's HTTP server.
#[derive(Serialize)]
struct DownloadReport<'a> {
    schema_version: u32,
    job_id: u64,
    queued_at: &'a str,
    completion_at: &'a str,
    status: &'static str,
}

fn timestamp_now() -> String {
    rfc3339(Timestamp::now(), Fraction::Nanos, UtcMark::Z)
}

// How a job the command waited on ended, short of failing: whole, or
// with only part of what it was asked for delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    Complete,
    Partial,
}

impl Ended {
    // The ending a job's status states, while it states one short of failing.
    fn of(status: &JobStatus) -> Option<Self> {
        match status {
            JobStatus::Complete => Some(Self::Complete),
            JobStatus::Partial => Some(Self::Partial),
            JobStatus::AwaitingQueueScripts
            | JobStatus::Queued
            | JobStatus::Downloading
            | JobStatus::Checking
            | JobStatus::Verifying
            | JobStatus::QueuedRepair
            | JobStatus::Repairing
            | JobStatus::QueuedExtract
            | JobStatus::Extracting
            | JobStatus::Moving
            | JobStatus::QueuedPostProcessing
            | JobStatus::PostProcessing
            | JobStatus::Sending
            | JobStatus::Failed { .. }
            | JobStatus::Paused
            | JobStatus::FetchingMetadata
            | JobStatus::CheckingFiles
            | JobStatus::Seeding
            | JobStatus::Stalled => None,
        }
    }

    // The report's word for it, as the job's status names it.
    fn status(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Partial => "partial",
        }
    }
}

fn write_report(
    path: &Path,
    job_id: JobId,
    queued_at: &str,
    completion_at: &str,
    ended: Ended,
) -> std::io::Result<()> {
    let report = DownloadReport {
        schema_version: 1,
        job_id: job_id.0,
        queued_at,
        completion_at,
        status: ended.status(),
    };
    let mut contents = weaver_json::to_vec_pretty(&report).map_err(std::io::Error::other)?;
    contents.push(b'\n');
    let at = Location::local(path);
    let file = Disk::local().open_blocking(&at, OpenMode::CreateNew)?;
    file.write_all_at(0, &contents)?;
    file.sync()?.noted(&at);
    Ok(())
}

// Why the report's acknowledgement was not taken.
#[derive(Debug)]
enum AckFault {
    NotAFile(PathBuf),
    TimedOut(PathBuf),
}

impl std::fmt::Display for AckFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAFile(path) => write!(
                f,
                "report acknowledgement {} is not a regular file",
                path.display()
            ),
            Self::TimedOut(path) => write!(
                f,
                "timed out waiting for report acknowledgement {}",
                path.display()
            ),
        }
    }
}

impl std::error::Error for AckFault {}

async fn wait_for_report_ack(path: &Path) -> std::io::Result<()> {
    const REPORT_ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
    const REPORT_ACK_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(25);

    match tokio::time::timeout(REPORT_ACK_TIMEOUT, async {
        loop {
            match Disk::local().stat(Location::local(path)).await {
                Ok(stat) if stat.is_plain_file() => return Ok(()),
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        AckFault::NotAFile(path.to_path_buf()),
                    ));
                }
                Err(error) if error.cause() == Cause::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            tokio::time::sleep(REPORT_ACK_POLL_INTERVAL).await;
        }
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            AckFault::TimedOut(path.to_path_buf()),
        )),
    }
}

// Why a standalone job has no delivery to report.
#[derive(Debug)]
enum NotEnded {
    Failed(JobFailure),
    EventsClosed,
    StatusUnread(SchedulerError),
}

impl std::fmt::Display for NotEnded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(failure) => write!(f, "{failure}"),
            Self::EventsClosed => {
                f.write_str("pipeline event stream closed before the job reached a terminal status")
            }
            Self::StatusUnread(error) => {
                write!(f, "could not read standalone job status: {error}")
            }
        }
    }
}

impl std::error::Error for NotEnded {}

async fn wait_for_job_terminal(
    events: &mut broadcast::Receiver<PipelineEvent>,
    handle: &SchedulerHandle,
    job_id: JobId,
) -> Result<Ended, NotEnded> {
    let mut status_tick = tokio::time::interval(std::time::Duration::from_millis(250));
    loop {
        tokio::select! {
            event = events.recv() => match event {
                // The pipeline announces a partial delivery as completed too, so
                // the job's status says which it was. One not yet stating its
                // ending is read again on the next tick.
                Ok(PipelineEvent::JobCompleted { job_id: completed }) if completed == job_id => {
                    if let Some(ended) = handle.get_job(job_id).ok().and_then(|job| Ended::of(&job.status)) {
                        return Ok(ended);
                    }
                }
                Ok(PipelineEvent::JobFailed { job_id: failed, failure }) if failed == job_id => return Err(NotEnded::Failed(failure)),
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(count)) => {
                    tracing::warn!(job_id = job_id.0, count, "standalone download event receiver lagged; checking job status");
                }
                Err(broadcast::error::RecvError::Closed) => return Err(NotEnded::EventsClosed),
            },
            _ = status_tick.tick() => match handle.get_job(job_id) {
                Ok(job) => match &job.status {
                    JobStatus::Failed { error } => return Err(NotEnded::Failed(error.clone())),
                    status => if let Some(ended) = Ended::of(status) {
                        return Ok(ended);
                    },
                },
                Err(error) => return Err(NotEnded::StatusUnread(error)),
            },
        }
    }
}

// Drain the database writer queue before the standalone `download` command
// exits. The pipeline it runs enqueues durable writes onto that queue
// (job-history archival via `try_queue_archive_job`, active-runtime state via
// `try_queue_write`); unlike `serve`, this path has no event-persistence task
// to run the final flush, so it must flush here or those writes can be dropped
// at process exit. Bounded so a stuck flush cannot hang the CLI.
async fn flush_writer_queue_on_exit(db: &Database) {
    const WRITER_FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
    match tokio::time::timeout(WRITER_FLUSH_TIMEOUT, db.flush_write_queue()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::warn!(error = %error, "failed to flush database writer queue on exit");
        }
        Err(_) => {
            tracing::warn!(
                timeout_secs = WRITER_FLUSH_TIMEOUT.as_secs(),
                "timed out flushing database writer queue on exit"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Ended, JobId, JobStatus, wait_for_report_ack, write_report};

    #[test]
    fn report_is_complete_and_never_overwrites_existing_evidence() {
        let directory = tempfile::tempdir().expect("temporary report directory");
        let path = directory.path().join("result.json");

        write_report(
            &path,
            JobId(42),
            "2026-08-03T00:00:00.000000000Z",
            "2026-08-03T00:00:01.000000000Z",
            Ended::Complete,
        )
        .expect("write report");
        let contents = std::fs::read_to_string(&path).expect("read report");
        assert!(contents.contains("\"schema_version\": 1"));
        assert!(contents.contains("\"job_id\": 42"));
        assert!(contents.contains("\"status\": \"complete\""));
        assert!(write_report(&path, JobId(43), "a", "b", Ended::Complete).is_err());
    }

    #[test]
    fn report_states_a_partial_job_as_partial() {
        let directory = tempfile::tempdir().expect("temporary report directory");
        let path = directory.path().join("result.json");
        let ended = Ended::of(&JobStatus::Partial).expect("a partial job has ended");

        write_report(&path, JobId(44), "a", "b", ended).expect("write report");
        let contents = std::fs::read_to_string(&path).expect("read report");
        assert!(contents.contains("\"status\": \"partial\""), "{contents}");
        assert_eq!(Ended::of(&JobStatus::Complete), Some(Ended::Complete));
        assert_eq!(Ended::of(&JobStatus::Downloading), None);
    }

    #[tokio::test]
    async fn report_ack_accepts_a_regular_file() {
        let directory = tempfile::tempdir().expect("temporary acknowledgement directory");
        let path = directory.path().join("result.ack");
        std::fs::write(&path, []).expect("write acknowledgement");

        wait_for_report_ack(&path)
            .await
            .expect("accept acknowledgement file");
    }
}
