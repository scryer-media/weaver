// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use tokio::sync::broadcast;
use tracing::{error, info};

use weaver_nntp::client::NntpClient;
use weaver_server_core::Database;
use weaver_server_core::events::model::PipelineEvent;
use weaver_server_core::events::publish::should_record_job_event;
use weaver_server_core::runtime::backlog_sizing::BacklogSizing;
use weaver_server_core::runtime::system_profile::SystemProfile;
use weaver_server_core::settings::Config;

pub(crate) struct RuntimeContext {
    pub profile: SystemProfile,
    pub backlog: BacklogSizing,
}

pub(crate) fn build_runtime_context(profile: SystemProfile) -> RuntimeContext {
    info!(
        cores = profile.cpu.physical_cores,
        storage = profile.disk.storage_class.profile_name(),
        iops = format!("{:.0}", profile.disk.random_read_iops),
        "system profile"
    );

    let sizing_memory = BacklogSizing::sizing_memory_bytes(
        profile.memory.available_bytes,
        profile.memory.cgroup_limit,
    );
    let backlog = BacklogSizing::for_runtime_memory(
        profile.memory.available_bytes,
        profile.memory.cgroup_limit,
    );
    info!(
        available_mb = profile.memory.available_bytes / (1024 * 1024),
        cgroup_limit_mb = profile
            .memory
            .cgroup_limit
            .map(|value| value / (1024 * 1024)),
        sizing_mb = sizing_memory / (1024 * 1024),
        backlog_base_mb = backlog.base_bytes / (1024 * 1024),
        pending_writes_per_file = backlog.pending_writes_per_file,
        "backlog limits sized from memory"
    );

    RuntimeContext { profile, backlog }
}

// When start-up could not learn the working directory's storage in time, the
// disk owner settles it once the pipeline exists, and the answer goes where
// the start-up value went: the pipeline's tuner and backlog limits, and the
// profile the system query reads. Nothing is asked again once it is known.
pub(crate) fn settle_late_classification(
    late: Option<weaver_server_core::operations::LateClassification>,
    storage: Arc<weaver_server_core::operations::StorageCapacity>,
    handle: weaver_server_core::SchedulerHandle,
    profile: Option<Arc<std::sync::RwLock<SystemProfile>>>,
) -> Option<tokio::task::JoinHandle<()>> {
    let settled = late?.settle(storage);
    Some(tokio::spawn(async move {
        let (storage_class, filesystem) = settled.await;
        if let Some(profile) = profile {
            let mut profile = profile
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            profile.disk.storage_class = storage_class.clone();
            profile.disk.filesystem = filesystem.clone();
        }
        handle.update_storage_classification(storage_class, filesystem);
    }))
}

pub(crate) fn build_nntp_client(
    config: &Config,
    profile: &SystemProfile,
    policy_registry: &weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
    proxies: &weaver_server_core::proxies::ProxyRuntime,
) -> Result<NntpClient, weaver_server_core::runtime::reload::NntpRuntimeFault> {
    let total_connections: usize = config
        .servers
        .iter()
        .filter(|server| server.active)
        .map(|server| server.connections as usize)
        .sum();
    let buffer_profile = weaver_nntp::connection::NntpBufferProfile::adaptive(
        weaver_server_core::runtime::memory_plan::nntp_sizing_memory_bytes(&profile.memory),
        total_connections,
    );
    // A list stored past the server limit starts with no pool, so the
    // operator can reach the UI and delete servers; a rebuild then puts the
    // shorter list in force.
    if let Some(refusal) =
        weaver_server_core::runtime::reload::server_list_past_limit(&config.servers)
    {
        tracing::error!("{refusal}");
        return weaver_server_core::runtime::reload::nntp_client(Vec::new());
    }
    let servers = weaver_server_core::runtime::reload::nntp_server_pool_configs(
        &config.servers,
        config.posting.enabled,
        proxies,
        &policy_registry.transfer_registry(),
        buffer_profile,
    )?;
    weaver_server_core::runtime::reload::nntp_client(servers)
}

pub(crate) async fn flush_server_transfer_usage(
    policy: Arc<weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry>,
    context: &'static str,
) {
    match tokio::task::spawn_blocking(move || policy.flush_usage()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            error!(error = %error, context, "failed to flush server download usage");
        }
        Err(error) => {
            error!(error = %error, context, "server download usage flush task failed");
        }
    }
}

// Spawn the event-persistence subscriber and return its `JoinHandle` so the
// shutdown path can await the final `flush_write_queue`. `shutdown` is an
// explicit exit signal: the broadcast channel's senders (held by the long-lived
// `SchedulerHandle` and its clones in the GraphQL schema, RSS/backup/watch
// services, etc.) outlive the pipeline, so `rx.recv()` never observes `Closed`
// at shutdown — the caller notifies `shutdown` to make the task drain and exit.
pub(crate) fn spawn_event_persistence_task(
    event_rx: broadcast::Receiver<PipelineEvent>,
    db: Database,
    shutdown: Arc<tokio::sync::Notify>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(panic) = tokio::spawn(persist_events(event_rx, db, shutdown)).await {
            tracing::error!(
                error = %panic,
                "CRITICAL: event persistence task panicked - events will not be recorded"
            );
        }
    })
}

// The timeline row a job's event is recorded as, at `now` unless the event
// says when what it reports happened: a repair failure is said as the job
// ends, and is recorded when its repair stopped running.
pub(crate) fn job_event_row(
    event: &PipelineEvent,
    now: i64,
) -> Option<weaver_server_core::JobEvent> {
    let gql = weaver_server_api::PipelineEventGql::from(event);
    let job_id = gql.job_id?;
    let timestamp = match event {
        PipelineEvent::RepairFailed {
            ended_at_ms: Some(ended_at),
            ..
        } => *ended_at,
        _ => now,
    };
    Some(weaver_server_core::JobEvent {
        job_id,
        timestamp,
        kind: weaver_server_core::history::event_kind::EventKind::from(gql.kind).into(),
        message: gql.message,
        file_id: gql.file_id,
    })
}

async fn persist_events(
    mut rx: broadcast::Receiver<PipelineEvent>,
    db: Database,
    shutdown: Arc<tokio::sync::Notify>,
) {
    let mut batch: Vec<weaver_server_core::JobEvent> = Vec::new();
    // Jobs whose terminal row was written before their terminal event was
    // sent; that event, when it comes, is not written again. An entry leaves
    // when its event arrives.
    let mut settled: std::collections::HashSet<u64> = std::collections::HashSet::new();
    // A job's terminal event waits here until every row sent before it, and
    // its own, have committed.
    let mut settles = db.keep_job_event_rows();
    let flush_interval = tokio::time::Duration::from_secs(1);
    let mut flush_tick = tokio::time::interval(flush_interval);
    flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    flush_tick.tick().await;

    loop {
        let recv = tokio::select! {
            result = rx.recv() => result,
            Some(first) = settles.recv() => {
                let mut waiting = vec![first];
                while let Ok(next) = settles.try_recv() {
                    waiting.push(next);
                }
                // Every event sent before a waiting terminal event is already
                // in the channel, since it was sent before the job's archive
                // was queued: take them all before the terminal rows.
                loop {
                    match rx.try_recv() {
                        Ok(event) => {
                            record_job_event(&event, &mut batch, &mut settled);
                        }
                        Err(broadcast::error::TryRecvError::Lagged(n)) => {
                            tracing::debug!(skipped = n, "event persistence lagged");
                        }
                        Err(_) => break,
                    }
                }
                for waiting in &waiting {
                    if let Some(row) = kept_job_event_row(&waiting.terminal) {
                        settled.insert(row.job_id);
                        batch.push(row);
                    }
                }
                flush_job_event_batch(&db, &mut batch).await;
                if let Err(error) = db.flush_write_queue().await {
                    tracing::warn!(%error, "failed to flush job event rows before a terminal event");
                }
                for waiting in waiting {
                    let _ = waiting.written.send(());
                }
                continue;
            }
            _ = flush_tick.tick(), if !batch.is_empty() => {
                flush_job_event_batch(&db, &mut batch).await;
                continue;
            }
            _ = shutdown.notified() => break,
        };

        match recv {
            Ok(event) => {
                let barrier = record_job_event(&event, &mut batch, &mut settled);
                if batch.len() >= 50 || barrier {
                    flush_job_event_batch(&db, &mut batch).await;
                }
                if barrier && let Err(error) = db.flush_write_queue().await {
                    tracing::warn!(%error, "failed to flush lifecycle event boundary");
                }
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                tracing::debug!(skipped = n, "event persistence lagged");
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }

    if !batch.is_empty() {
        flush_job_event_batch(&db, &mut batch).await;
    }
    if let Err(error) = db.flush_write_queue().await {
        tracing::warn!(error = %error, "failed to flush final job event writes");
    }
}

// Add the event's row to the batch. True when the event is a boundary the
// rows written so far must commit at. A terminal event whose row was written
// before it was sent adds nothing and is no boundary.
fn record_job_event(
    event: &PipelineEvent,
    batch: &mut Vec<weaver_server_core::JobEvent>,
    settled: &mut std::collections::HashSet<u64>,
) -> bool {
    if let PipelineEvent::JobCompleted { job_id } | PipelineEvent::JobFailed { job_id, .. } = event
        && settled.remove(&job_id.0)
    {
        return false;
    }
    let barrier = matches!(
        event,
        PipelineEvent::RepairComplete { .. }
            | PipelineEvent::EmbeddedProtectionReplaced { .. }
            | PipelineEvent::JobCompleted { .. }
            | PipelineEvent::JobFailed { .. }
            | PipelineEvent::JobCancelled { .. }
    );
    if let Some(row) = kept_job_event_row(event) {
        batch.push(row);
    }
    barrier
}

// The job event row an event is kept as, if it is kept.
fn kept_job_event_row(event: &PipelineEvent) -> Option<weaver_server_core::JobEvent> {
    if !should_record_job_event(event) {
        return None;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    job_event_row(event, now)
}

async fn flush_job_event_batch(db: &Database, batch: &mut Vec<weaver_server_core::JobEvent>) {
    if batch.is_empty() {
        return;
    }
    let events = std::mem::take(batch);
    if let Err(error) = db.queue_job_events(events).await {
        tracing::warn!(error = %error, "failed to queue job events");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_core::history::event_kind::{EventKind, StoredEventKind};
    use weaver_server_core::history::queries::HistoryQueries;
    use weaver_server_core::history::timeline::HistoryTimelineQueries;
    use weaver_server_core::proxies::ProxiesNetworkPersistenceQueries;
    use weaver_server_core::proxies::ProxiesPersistenceQueries;
    use weaver_server_core::servers::persistence::ServersPersistenceQueries;
    use weaver_server_core::settings::service::SettingsServiceQueries;

    use weaver_server_core::jobs::ids::JobId;

    // The memory plan counts the NNTP read buffers by its own copy of the
    // engine's two figures; they must stay the engine's.
    #[test]
    fn the_memory_plan_counts_the_nntp_read_buffers_the_engine_sizes() {
        use weaver_server_core::runtime::memory_plan;
        assert_eq!(
            memory_plan::NNTP_READ_MEMORY_SHARE,
            weaver_nntp::connection::READ_BUFFER_MEMORY_SHARE
        );
        assert_eq!(
            memory_plan::NNTP_READ_BUDGET_MAX_BYTES,
            weaver_nntp::connection::READ_BUFFER_BUDGET_MAX
        );
    }

    fn test_profile() -> SystemProfile {
        use weaver_server_core::runtime::system_profile::{
            CpuProfile, DiskProfile, FilesystemType, MemoryProfile, StorageKind,
        };
        SystemProfile {
            cpu: CpuProfile {
                physical_cores: 2,
                logical_cores: 2,
                simd: Default::default(),
                cgroup_limit: None,
            },
            memory: MemoryProfile {
                total_bytes: 1024 * 1024 * 1024,
                available_bytes: 1024 * 1024 * 1024,
                cgroup_limit: None,
                guessed: false,
            },
            disk: DiskProfile {
                storage_class: StorageKind::Unknown,
                filesystem: FilesystemType::Unknown("test".into()),
                sequential_write_mbps: 0.0,
                random_read_iops: 0.0,
                same_filesystem: true,
            },
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_client_dials_through_the_server_route() {
        use tokio::io::AsyncWriteExt;
        use weaver_server_core::proxies::{
            Consumer, EgressBinding, EgressInterface, LegPath, ProxyRuntime, RouteLeg,
            RoutingPolicy,
        };

        // A reachable server: a client that ignored the route would connect
        // here on the system route and read the greeting.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accept = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let _ = socket.write_all(b"200 ready\r\n").await;
            }
        });

        let db = Database::open_in_memory().unwrap();
        db.insert_server(&weaver_server_core::servers::ServerConfig {
            id: 7,
            host: "127.0.0.1".into(),
            port,
            tls: false,
            username: None,
            password: None,
            connections: 2,
            active: true,
            supports_pipelining: true,
            pipelining_depth: Some(4),
            tls_name_mismatch_certificate_der: Some(vec![1, 2, 3]),
            posting_allowed: false,
            priority: 0,
            backfill: false,
            retention_days: 0,
            max_download_speed: 0,
            download_quota: Default::default(),
            tls_ca_cert: None,
        })
        .unwrap();
        // The only leg leaves through an interface this host does not have.
        let egress = db
            .create_egress_interface(&EgressInterface {
                id: 0,
                name: "tunnel".into(),
                binding: EgressBinding::Interface {
                    name: "weaver-absent0".into(),
                },
                enabled: true,
                download_bps: None,
                upload_bps: None,
                quota: Default::default(),
            })
            .unwrap();
        db.save_proxy_routing_policy(
            Consumer::Server(7),
            &RoutingPolicy {
                legs: vec![RouteLeg {
                    egress_id: egress.id,
                    weight: 100,
                    path: LegPath::Direct,
                }],
                ..Default::default()
            },
        )
        .unwrap();

        let config = db.load_config().unwrap();
        let registry =
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                db.clone(),
                &config.servers,
            )
            .unwrap();
        let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
        let client = build_nntp_client(&config, &test_profile(), &registry, &proxies).unwrap();

        let server = client.pool().server_configs()[0].clone();
        assert_eq!(server.pipelining_depth, Some(4));
        assert_eq!(
            server.tls_name_mismatch_certificate_der.as_deref(),
            Some(&[1, 2, 3][..])
        );
        assert!(
            tokio::task::spawn_blocking(move || {
                weaver_nntp::BlockingNntpConnection::connect(&server).is_err()
            })
            .await
            .unwrap(),
            "a server whose route cannot leave must not fall back to the system route"
        );
        accept.abort();
    }

    #[tokio::test]
    async fn persist_events_keeps_job_events_and_skips_integration_events() {
        let db = Database::open_in_memory().unwrap();
        let (tx, rx) = broadcast::channel(8);

        let shutdown = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn(persist_events(rx, db.clone(), shutdown));
        tx.send(PipelineEvent::JobCreated {
            job_id: JobId(7),
            name: "test-job".to_string(),
            total_files: 1,
            total_bytes: 1024,
        })
        .unwrap();
        tx.send(PipelineEvent::JobPaused { job_id: JobId(7) })
            .unwrap();
        drop(tx);

        task.await.unwrap();

        let job_events = db.get_job_events(7).unwrap();
        assert_eq!(job_events.len(), 2);
        assert!(
            db.list_integration_events_after(None, None, None)
                .unwrap()
                .is_empty()
        );
    }

    // A demotion is a row of the job's event history: its kind, the member,
    // the reason in words and as its label, and when it happened.
    #[tokio::test]
    async fn an_archive_demotion_is_kept_in_the_job_event_history() {
        let db = Database::open_in_memory().unwrap();
        let (tx, rx) = broadcast::channel(8);
        let task = tokio::spawn(persist_events(
            rx,
            db.clone(),
            Arc::new(tokio::sync::Notify::new()),
        ));
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        tx.send(PipelineEvent::ArchiveDemoted {
            job_id: JobId(7),
            member: "lantern.tar".to_string(),
            container: "tar".to_string(),
            reason: weaver_server_core::jobs::give_up_reason::GiveUpReason::Unrepairable,
        })
        .unwrap();
        drop(tx);
        task.await.unwrap();

        let events = db.get_job_events(7).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::ArchiveDemoted.into());
        assert_eq!(
            events[0].message,
            "lantern.tar: tar archive given up because its damage could not be repaired (unrepairable)"
        );
        assert!(events[0].timestamp >= before);
        assert!(events[0].file_id.is_none());
    }

    // A listing's note is a row of the job's event history: its kind and
    // the file and listing in words.
    #[tokio::test]
    async fn a_listing_mismatch_is_kept_in_the_job_event_history() {
        let db = Database::open_in_memory().unwrap();
        let (tx, rx) = broadcast::channel(8);
        let task = tokio::spawn(persist_events(
            rx,
            db.clone(),
            Arc::new(tokio::sync::Notify::new()),
        ));
        tx.send(PipelineEvent::SfvMismatch {
            job_id: JobId(7),
            file: "lantern.mkv".to_string(),
            listing: "lantern.sfv".to_string(),
        })
        .unwrap();
        drop(tx);
        task.await.unwrap();

        let events = db.get_job_events(7).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::SfvMismatch.into());
        assert_eq!(
            events[0].message,
            "lantern.mkv does not match its CRC32 in lantern.sfv"
        );
        assert!(events[0].file_id.is_none());
    }

    #[tokio::test]
    async fn embedded_repair_warning_survives_database_reopen() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("events.db");
        let db = Database::open(&path).unwrap();
        let (tx, rx) = broadcast::channel(8);
        let task = tokio::spawn(persist_events(
            rx,
            db.clone(),
            Arc::new(tokio::sync::Notify::new()),
        ));
        let warning = PipelineEvent::EmbeddedProtectionReplaced {
            job_id: JobId(7),
            blocks_repaired: 3,
        };
        assert_eq!(
            weaver_server_core::events::publish::pipeline_job_id(&warning),
            Some(7)
        );
        tx.send(warning).unwrap();
        tx.send(PipelineEvent::JobCompleted { job_id: JobId(7) })
            .unwrap();
        drop(tx);
        task.await.unwrap();
        drop(db);

        let reopened = Database::open(&path).unwrap();
        let events = reopened.get_job_events(7).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].kind, EventKind::RepairComplete.into());
        assert!(events[0].message.starts_with("3 blocks repaired."));
        assert!(
            events[0]
                .message
                .contains("original carrier could not be restored byte for byte")
        );
        assert_eq!(events[1].kind, EventKind::JobCompleted.into());
        assert!(events[0].file_id.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn persist_events_flushes_partial_batches_while_events_continue() {
        let db = Database::open_in_memory().unwrap();
        let (tx, rx) = broadcast::channel(64);

        let shutdown = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn(persist_events(rx, db.clone(), shutdown));
        // Keep the stream busy on the paused clock: one event per 50 ms, never
        // idle, never closed and never near the 50-event batch size. Only the
        // periodic flush can make an event visible.
        let mut sent = 0;
        loop {
            tx.send(PipelineEvent::JobPaused { job_id: JobId(7) })
                .unwrap();
            sent += 1;
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
            db.flush_write_queue().await.unwrap();
            if !db.get_job_events(7).unwrap().is_empty() {
                break;
            }
        }
        assert!(
            sent < 50,
            "event persistence should flush partial batches without waiting for an idle event stream ({sent} sent)"
        );

        drop(tx);
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn repair_boundary_flushes_before_the_periodic_deadline_or_shutdown() {
        let db = Database::open_in_memory().unwrap();
        let (tx, rx) = broadcast::channel(64);
        let shutdown = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn(persist_events(rx, db.clone(), shutdown.clone()));
        // Let the interval's immediate first tick finish before sending a batch.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let started = tokio::time::Instant::now();
        for id in [7, 8] {
            tx.send(PipelineEvent::JobPaused { job_id: JobId(id) })
                .unwrap();
            tx.send(PipelineEvent::RepairComplete {
                job_id: JobId(id),
                slices_repaired: 3,
            })
            .unwrap();
        }
        // Yield to the subscriber and SQLite worker, without advancing time,
        // closing the channel, reaching the batch size or notifying shutdown.
        while db.get_job_events(8).unwrap().len() != 2 {
            tokio::task::yield_now().await;
        }
        assert_eq!(tokio::time::Instant::now(), started);
        for id in [7, 8] {
            let events = db.get_job_events(id).unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events[1].kind, EventKind::RepairComplete.into());
        }
        shutdown.notify_one();
        task.await.unwrap();
    }

    // A job's terminal event, sent as the pipeline sends it once the job's
    // archive has committed: after the rows keeper has answered.
    fn send_terminal_after_its_rows(
        db: &Database,
        tx: &broadcast::Sender<PipelineEvent>,
        terminal: PipelineEvent,
    ) -> tokio::task::JoinHandle<()> {
        let db = db.clone();
        let tx = tx.clone();
        tokio::spawn(async move {
            if let Some(keeper) = db.job_event_rows_keeper()
                && let Some(written) = keeper.settle(terminal.clone()).await
            {
                let _ = written.await;
            }
            tx.send(terminal).unwrap();
        })
    }

    // Once a job's terminal event is heard, its event list is final: every
    // row of an event sent before it, held in the subscriber's batch, and the
    // terminal row are committed, and no row of the job is written after.
    async fn the_event_list_is_final_when_the_terminal_event_is_heard(db: Database) {
        let (tx, rx) = broadcast::channel(64);
        let mut client = tx.subscribe();
        let shutdown = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn(persist_events(rx, db.clone(), shutdown.clone()));
        // The subscriber holds the rows from its first answer on.
        tokio::task::yield_now().await;
        while db.job_event_rows_keeper().is_none() {
            tokio::task::yield_now().await;
        }

        // Events that commit at no boundary of their own: without the wait
        // they sit in the batch for up to the periodic flush.
        tx.send(PipelineEvent::JobPaused { job_id: JobId(7) })
            .unwrap();
        tx.send(PipelineEvent::JobResumed { job_id: JobId(7) })
            .unwrap();
        tx.send(PipelineEvent::DownloadStarted { job_id: JobId(7) })
            .unwrap();
        let sent = send_terminal_after_its_rows(
            &db,
            &tx,
            PipelineEvent::JobFailed {
                job_id: JobId(7),
                failure: weaver_server_core::jobs::job_failure::JobFailure::files_damaged(
                    "no file was delivered whole",
                ),
            },
        );

        loop {
            let event = client.recv().await.unwrap();
            if matches!(event, PipelineEvent::JobFailed { job_id, .. } if job_id == JobId(7)) {
                break;
            }
        }
        let kinds = |db: &Database| -> Vec<StoredEventKind> {
            db.get_job_events(7)
                .unwrap()
                .into_iter()
                .map(|event| event.kind)
                .collect()
        };
        let heard = kinds(&db);
        assert_eq!(
            heard,
            [
                EventKind::JobPaused,
                EventKind::JobResumed,
                EventKind::DownloadStarted,
                EventKind::JobFailed,
            ]
            .map(StoredEventKind::from),
            "the job's event list when its terminal event is heard"
        );
        sent.await.unwrap();

        // A later boundary of another job: the subscriber has taken the
        // terminal event off the channel by the time it commits.
        tx.send(PipelineEvent::RepairComplete {
            job_id: JobId(8),
            slices_repaired: 1,
        })
        .unwrap();
        while db.get_job_events(8).unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            kinds(&db),
            heard,
            "a row of the job was written after its terminal event"
        );

        shutdown.notify_one();
        task.await.unwrap();
        db.flush_write_queue().await.unwrap();
        assert_eq!(kinds(&db), heard);
    }

    #[tokio::test]
    async fn the_event_list_is_final_when_the_terminal_event_is_heard_in_memory() {
        the_event_list_is_final_when_the_terminal_event_is_heard(
            Database::open_in_memory().unwrap(),
        )
        .await;
    }

    #[tokio::test]
    async fn the_event_list_is_final_when_the_terminal_event_is_heard_on_disk() {
        let root = tempfile::tempdir().unwrap();
        the_event_list_is_final_when_the_terminal_event_is_heard(
            Database::open(&root.path().join("events.db")).unwrap(),
        )
        .await;
    }

    // With no subscriber keeping the rows, a terminal event is not held.
    #[tokio::test]
    async fn a_terminal_event_is_not_held_without_a_rows_keeper() {
        let db = Database::open_in_memory().unwrap();
        assert!(db.job_event_rows_keeper().is_none());
        let settles = db.keep_job_event_rows();
        drop(settles);
        let keeper = db.job_event_rows_keeper().expect("the keeper was taken");
        assert!(
            keeper
                .settle(PipelineEvent::JobCompleted { job_id: JobId(7) })
                .await
                .is_none()
        );
    }
}
