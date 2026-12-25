// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::error::InternalFault;
use crate::settings::SharedConfig;
use crate::{NntpRuntimeActivation, SchedulerError, SchedulerHandle};

// Why no NNTP pool was built from the stored servers.
#[derive(Debug, thiserror::Error)]
pub enum NntpRuntimeFault {
    #[error(
        "{stored} servers are stored and Weaver takes at most {max}; delete {} of them",
        stored - max
    )]
    ServersPastLimit { stored: usize, max: usize },
    // Why the network layer built no route for a server.
    #[error("{0}")]
    Route(crate::proxies::RouteError),
    #[error("{0}")]
    PoolTooLarge(weaver_nntp::pool::PoolTooLarge),
}

// Pool settings for every active server, in dial order. Startup and every
// rebuild take their NNTP client from here, so a server's route, adopted
// certificate and proven pipelining depth apply from the first connection
// after a restart exactly as they do after a change. With posting off no
// server gets a posting route or may be posted to, whatever is saved; with
// it on, a server may be posted to only when the operator allowed it.
pub fn nntp_server_pool_configs(
    configured_servers: &[crate::servers::ServerConfig],
    posting_enabled: bool,
    proxy_runtime: &crate::proxies::ProxyRuntime,
    transfer_registry: &weaver_nntp::transfer::ServerTransferRegistry,
    buffer_profile: weaver_nntp::connection::NntpBufferProfile,
) -> Result<Vec<weaver_nntp::pool::ServerPoolConfig>, NntpRuntimeFault> {
    use weaver_nntp::transfer::StableServerId;

    if let Some(refusal) = server_list_past_limit(configured_servers) {
        return Err(refusal);
    }
    let mut active: Vec<&crate::servers::ServerConfig> = configured_servers
        .iter()
        .filter(|server| server.active)
        .collect();
    active.sort_by_key(|server| (server.priority, server.id));
    active
        .iter()
        .map(|server| {
            let dialer = proxy_runtime
                .network
                .nntp_dialer(
                    server.id,
                    server.connections,
                    std::time::Duration::from_secs(30),
                )
                .map_err(NntpRuntimeFault::Route)?;
            // A server without a posting route posts on its download route.
            let (posting_allowed, post_dialer) =
                post_route(posting_enabled && server.posting_allowed, server.id, || {
                    proxy_runtime.network.nntp_post_dialer(
                        server.id,
                        server.connections,
                        std::time::Duration::from_secs(30),
                    )
                });
            Ok(weaver_nntp::pool::ServerPoolConfig {
                server: weaver_nntp::ServerConfig {
                    host: server.host.clone(),
                    port: server.port,
                    tls: server.tls,
                    username: server.username.clone(),
                    password: server.password.clone(),
                    tls_ca_cert: server.tls_ca_cert.clone(),
                    tls_name_mismatch_certificate_der: server
                        .tls_name_mismatch_certificate_der
                        .clone(),
                    buffer_profile,
                    pipelining: weaver_nntp::PipeliningCapability::Known(
                        server.supports_pipelining,
                    ),
                    pipelining_depth: server.pipelining_depth,
                    ..weaver_nntp::ServerConfig::new(dialer)
                },
                max_connections: server.connections as usize,
                group: server.priority,
                backfill: server.backfill,
                retention_days: server.retention_days,
                stable_id: StableServerId(server.id),
                transfer_control: Some(transfer_registry.control(StableServerId(server.id))),
                post_dialer,
                posting_allowed,
            })
        })
        .collect()
}

// Whether a server may be posted to, and its posting dialer. A posting route
// that cannot be built leaves the server not posted to, with no posting
// dialer, and never falls back to the download route; its downloads go on.
// The warning names the server's id only: the route's error may carry a
// proxy's address or login.
fn post_route<D, E>(
    posting_allowed: bool,
    server_id: impl std::fmt::Display,
    dial: impl FnOnce() -> Result<Option<D>, E>,
) -> (bool, Option<D>) {
    if !posting_allowed {
        return (false, None);
    }
    match dial() {
        Ok(post_dialer) => (true, post_dialer),
        Err(_) => {
            tracing::warn!(
                server = %server_id,
                "the server's posting route could not be built; it is not posted to"
            );
            (false, None)
        }
    }
}

// Why a stored server list cannot be put in force, if it cannot: more than
// `MAX_PROVIDERS` servers. An upgrade trims a list an older version stored
// past the limit, once; a list written past it afterwards (a restored
// backup, an imported settings file, an environment seed) is left as stored
// and no pool is built for it.
pub fn server_list_past_limit(
    configured_servers: &[crate::servers::ServerConfig],
) -> Option<NntpRuntimeFault> {
    let stored = configured_servers.len();
    let max = weaver_nntp::MAX_PROVIDERS;
    (stored > max).then_some(NntpRuntimeFault::ServersPastLimit { stored, max })
}

// The NNTP client for one generation of pool settings. A server list past
// `MAX_PROVIDERS` is refused in words.
pub fn nntp_client(
    servers: Vec<weaver_nntp::pool::ServerPoolConfig>,
) -> Result<weaver_nntp::client::NntpClient, NntpRuntimeFault> {
    weaver_nntp::client::NntpClient::try_new(weaver_nntp::client::NntpClientConfig {
        servers,
        max_idle_age: std::time::Duration::from_mins(5),
        max_retries_per_server: 1,
        soft_timeout: std::time::Duration::from_secs(15),
    })
    .map_err(NntpRuntimeFault::PoolTooLarge)
}

pub async fn rebuild_nntp_from_config(
    config: &SharedConfig,
    handle: &SchedulerHandle,
) -> Result<NntpRuntimeActivation, SchedulerError> {
    let policy_registry = handle
        .server_transfer_policy()
        .ok_or_else(|| SchedulerError::Internal(InternalFault::TransferPolicyMissing))?;
    let transfer_registry = policy_registry.transfer_registry();
    let proxy_runtime = handle
        .proxy_runtime()
        .ok_or_else(|| SchedulerError::Internal(InternalFault::ProxyRuntimeMissing))?;

    let (configured_servers, posting_enabled) = {
        let config = config.read().await;
        (config.servers.clone(), config.posting.enabled)
    };
    let registry = std::sync::Arc::clone(&policy_registry);
    let servers = configured_servers.clone();
    let memory = tokio::task::spawn_blocking(move || {
        registry
            .reconfigure(&servers)
            .map(|()| super::system_probe::detect_memory())
    })
    .await
    .map_err(|error| SchedulerError::Internal(InternalFault::TransferPolicyTask(error)))?
    .map_err(|error| SchedulerError::Internal(InternalFault::TransferPolicy(error)))?;

    let servers = nntp_server_pool_configs(
        &configured_servers,
        posting_enabled,
        &proxy_runtime,
        &transfer_registry,
        weaver_nntp::connection::NntpBufferProfile::adaptive(
            weaver_server_base::runtime::memory_plan::nntp_sizing_memory_bytes(&memory),
            configured_servers
                .iter()
                .filter(|server| server.active)
                .map(|server| server.connections as usize)
                .sum(),
        ),
    )
    .map_err(|error| SchedulerError::Internal(InternalFault::NntpRuntime(error.into())))?;
    let total: usize = servers.iter().map(|server| server.max_connections).sum();
    tracing::info!(
        active_server_count = servers.len(),
        total_connections = total,
        "building NNTP runtime generation"
    );
    let client = nntp_client(servers)
        .map_err(|error| SchedulerError::Internal(InternalFault::NntpRuntime(error.into())))?;

    let activation = handle.rebuild_nntp(client, total).await?;
    let mut changes = handle.subscribe_job_changes();
    loop {
        if handle
            .nntp_runtime_activation()
            .is_some_and(|active| active.generation >= activation.generation)
        {
            break;
        }
        if handle.is_closed() {
            return Err(SchedulerError::ChannelClosed);
        }
        changes
            .changed()
            .await
            .map_err(|_| SchedulerError::ChannelClosed)?;
    }
    Ok(activation)
}

#[cfg(test)]
mod tests {
    use crate::Database;
    use crate::proxies::ProxiesNetworkPersistenceQueries;
    use crate::servers::persistence::ServersPersistenceQueries;
    use crate::settings::Config;
    use crate::settings::SettingsSchedulesQueries;
    use crate::settings::service::SettingsServiceQueries;
    use std::sync::Arc;

    use tokio::sync::{RwLock, broadcast};

    use super::*;
    use crate::persistence::sql_runtime::SqlRuntime;
    use crate::servers::{ServerConfig, ServerDownloadQuotaConfig};
    use crate::{PipelineMetrics, SharedPipelineState};
    use weaver_server_base::events::model::PipelineEvent;

    fn server(id: u32) -> ServerConfig {
        ServerConfig {
            id,
            host: format!("news-{id}.example.com"),
            port: 563,
            tls: true,
            username: None,
            password: None,
            connections: 2,
            active: true,
            supports_pipelining: true,
            pipelining_depth: None,
            tls_name_mismatch_certificate_der: None,
            posting_allowed: false,
            priority: 0,
            backfill: false,
            retention_days: 0,
            max_download_speed: 0,
            download_quota: ServerDownloadQuotaConfig::default(),
            tls_ca_cert: None,
        }
    }

    #[tokio::test]
    async fn policy_reconfigure_failure_preserves_prior_generation() {
        let db = Database::open_in_memory().unwrap();
        let server = server(41);
        db.insert_server(&server).unwrap();
        let policy = Arc::new(
            crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                db.clone(),
                std::slice::from_ref(&server),
            )
            .unwrap(),
        );
        let proxies =
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap();
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "DROP TABLE server_download_usage",
                &[],
            )
            .await?;
            Ok(())
        })
        .unwrap();

        let config: SharedConfig = Arc::new(RwLock::new(Config {
            upload_cap: None,
            seeding: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: "/tmp/weaver-runtime-reload-test".to_string(),
            hardware_profile: None,
            intermediate_dir: None,
            complete_dir: None,
            servers: vec![server],
            categories: Vec::new(),
            retry: None,
            bandwidth: Default::default(),
            cleanup_after_extract: None,
            delete_failed_job_files: None,
            history_retention_days: None,
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            watch_folder: crate::watch_folder::WatchFolderConfig::default(),
            duplicate_policy: Default::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        }));

        let (event_tx, _) = broadcast::channel::<PipelineEvent>(1);
        let state = SharedPipelineState::new(PipelineMetrics::new(), Vec::new());
        let handle = SchedulerHandle::new(event_tx, state);
        handle.set_server_transfer_policy(policy);
        handle.set_proxy_runtime(proxies);
        let error = rebuild_nntp_from_config(&config, &handle)
            .await
            .expect_err("policy failure must not replace the active generation");
        assert!(error.to_string().contains("transfer policies"));
        assert_eq!(handle.job_revision(), 0);
        assert!(handle.nntp_pool().is_none());
    }

    #[tokio::test]
    async fn missing_policy_registry_preserves_prior_generation() {
        let config: SharedConfig = Arc::new(RwLock::new(Config {
            upload_cap: None,
            seeding: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: "/tmp/weaver-runtime-reload-missing-policy-test".to_string(),
            hardware_profile: None,
            intermediate_dir: None,
            complete_dir: None,
            servers: vec![server(42)],
            categories: Vec::new(),
            retry: None,
            bandwidth: Default::default(),
            cleanup_after_extract: None,
            delete_failed_job_files: None,
            history_retention_days: None,
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            watch_folder: crate::watch_folder::WatchFolderConfig::default(),
            duplicate_policy: Default::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        }));

        let (event_tx, _) = broadcast::channel::<PipelineEvent>(1);
        let state = SharedPipelineState::new(PipelineMetrics::new(), Vec::new());
        let handle = SchedulerHandle::new(event_tx, state);
        let error = rebuild_nntp_from_config(&config, &handle)
            .await
            .expect_err("missing policy registry must not replace the active generation");
        assert!(error.to_string().contains("registry unavailable"));
        assert_eq!(handle.job_revision(), 0);
        assert!(handle.nntp_pool().is_none());
    }
    #[tokio::test]
    async fn scheduled_server_activation_failure_is_retried_not_treated_as_unchanged() {
        let db = Database::open_in_memory().unwrap();
        db.insert_server(&server(42)).unwrap();
        let config = Arc::new(RwLock::new(db.load_config().unwrap()));

        let (events, _) = broadcast::channel(1);
        let handle = SchedulerHandle::new(
            events,
            SharedPipelineState::new(PipelineMetrics::new(), vec![]),
        );
        let service =
            crate::servers::service::ServersService::new(db.clone(), config.clone(), handle);
        // No transfer-policy registry: activation must fail before a new generation,
        // and the stored row is put back so a restart retries the same change.
        for _ in 0..2 {
            assert!(service.set_active(42, false).await.is_err());
            assert!(db.load_config().unwrap().servers[0].active);
            assert!(config.read().await.servers[0].active);
        }
    }

    // A server rule's rebuild waits for the pipeline to run, which it does
    // only after the start: the global limit and the split in force at the
    // start are taken without waiting for it.
    #[tokio::test]
    async fn the_start_takes_the_scheduled_limits_ahead_of_a_waiting_server_rule() {
        use crate::bandwidth::schedule::{ScheduleServices, spawn_evaluator_with_services};
        use crate::bandwidth::{ScheduleAction, SpeedLimitChange, SpeedTarget};
        let db = Database::open_in_memory().unwrap();
        let provider = server(42);
        db.insert_server(&provider).unwrap();
        let config = Arc::new(RwLock::new(db.load_config().unwrap()));
        let registry = Arc::new(
            crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                db.clone(),
                &[provider],
            )
            .unwrap(),
        );

        let temp = tempfile::tempdir().unwrap();
        let (mut runtime, _, _) = crate::pipeline::tests::new_direct_pipeline(&temp).await;
        let state = crate::pipeline::test_support::shared_state(&runtime);
        let handle = SchedulerHandle::new(
            crate::pipeline::test_support::event_tx(&runtime),
            state.clone(),
        );
        handle.set_server_transfer_policy(registry);
        handle.set_proxy_runtime(
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap(),
        );
        let rule = |id: &str, action| crate::bandwidth::ScheduleEntry {
            id: id.into(),
            enabled: true,
            label: String::new(),
            days: vec![],
            time: "00:00".into(),
            times: vec![],
            every_hour_at_minute: None,
            action,
        };
        let limit = |target, bytes_per_sec| SpeedLimitChange {
            target,
            bytes_per_sec: Some(bytes_per_sec),
            upload_bytes_per_sec: None,
        };
        let schedules = Arc::new(RwLock::new(vec![
            rule(
                "speed",
                ScheduleAction::SpeedLimit {
                    limits: vec![
                        limit(SpeedTarget::Server(42), 700),
                        limit(SpeedTarget::Global, 1_000),
                    ],
                },
            ),
            rule(
                "split",
                ScheduleAction::BandwidthSplit {
                    usenet_pct: Some(60),
                },
            ),
        ]));
        let (mut task, mut ready) = spawn_evaluator_with_services(
            handle.clone(),
            schedules,
            ScheduleServices {
                servers: Some(crate::servers::service::ServersService::new(
                    db.clone(),
                    config,
                    handle,
                )),
                db: Some(db),
                ..Default::default()
            },
        );

        task.start_global_limits(&mut runtime).await;

        assert_eq!(runtime.torrent_start_rates().download, Some(400));
        let mut changes = state.queue.subscribe();
        while state.queue.read(|inner| inner.globals.nntp_generation) == 0 {
            changes.changed().await.unwrap();
        }
        tokio::select! {
            biased;
            _ = &mut ready => panic!("the first pass ended before the server's limit activated"),
            () = std::future::ready(()) => {}
        }
        crate::pipeline::test_support::apply_queue_intents(&mut runtime).await;
        ready.await.unwrap().unwrap();
        task.shutdown().await;
    }

    #[tokio::test]
    async fn scheduled_server_activation_gates_startup_readiness() {
        use crate::bandwidth::schedule::{ScheduleServices, spawn_evaluator_with_services};
        let db = Database::open_in_memory().unwrap();
        let provider = server(42);
        db.insert_server(&provider).unwrap();
        let config = Arc::new(RwLock::new(db.load_config().unwrap()));
        let registry = Arc::new(
            crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                db.clone(),
                &[provider],
            )
            .unwrap(),
        );

        let temp = tempfile::tempdir().unwrap();
        let (mut runtime, _, _) = crate::pipeline::tests::new_direct_pipeline(&temp).await;
        let state = crate::pipeline::test_support::shared_state(&runtime);
        let handle = SchedulerHandle::new(
            crate::pipeline::test_support::event_tx(&runtime),
            state.clone(),
        );
        handle.set_server_transfer_policy(registry);
        handle.set_proxy_runtime(
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap(),
        );
        let schedules = Arc::new(RwLock::new(vec![crate::bandwidth::ScheduleEntry {
            id: "provider-hold".into(),
            enabled: true,
            label: String::new(),
            days: vec![],
            time: "00:00".into(),
            times: vec![],
            every_hour_at_minute: None,
            action: crate::bandwidth::ScheduleAction::SetServerActive {
                server_id: 42,
                active: false,
            },
        }]));
        let (task, mut ready) = spawn_evaluator_with_services(
            handle.clone(),
            schedules,
            ScheduleServices {
                servers: Some(crate::servers::service::ServersService::new(
                    db.clone(),
                    config,
                    handle,
                )),
                db: Some(db),
                ..Default::default()
            },
        );
        let mut changes = state.queue.subscribe();
        while state.queue.read(|inner| inner.globals.nntp_generation) == 0 {
            changes.changed().await.unwrap();
        }
        tokio::select! {
            biased;
            _ = &mut ready => panic!("startup became ready before server hold activated"),
            () = std::future::ready(()) => {}
        }
        crate::pipeline::test_support::apply_queue_intents(&mut runtime).await;
        ready.await.unwrap().unwrap();
        task.shutdown().await;
    }

    #[tokio::test]
    async fn scheduled_server_activation_persists_and_only_rebuilds_nntp_generations() {
        let db = Database::open_in_memory().unwrap();
        let provider = server(42);
        db.insert_server(&provider).unwrap();
        let config = Arc::new(RwLock::new(db.load_config().unwrap()));
        let registry = Arc::new(
            crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                db.clone(),
                std::slice::from_ref(&provider),
            )
            .unwrap(),
        );

        let temp = tempfile::tempdir().unwrap();
        let (mut runtime, _, _) = crate::pipeline::tests::new_direct_pipeline(&temp).await;
        let state = crate::pipeline::test_support::shared_state(&runtime);
        let handle = SchedulerHandle::new(
            crate::pipeline::test_support::event_tx(&runtime),
            state.clone(),
        );
        handle.set_server_transfer_policy(registry);
        handle.set_proxy_runtime(
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap(),
        );
        let pipeline = tokio::spawn(async move {
            let _temp = temp;
            runtime.run().await;
        });
        let service = crate::servers::service::ServersService::new(
            db.clone(),
            config.clone(),
            handle.clone(),
        );
        service.set_active(42, false).await.unwrap();
        assert_eq!(
            handle.nntp_runtime_activation(),
            Some(NntpRuntimeActivation {
                generation: 1,
                configured_connections: 0
            })
        );
        assert!(!db.load_config().unwrap().servers[0].active);
        service.set_active(42, true).await.unwrap();
        assert_eq!(
            handle.nntp_runtime_activation(),
            Some(NntpRuntimeActivation {
                generation: 2,
                configured_connections: 2
            })
        );
        assert!(db.load_config().unwrap().servers[0].active);
        assert!(config.read().await.servers[0].active);
        service.set_active(42, true).await.unwrap();
        assert!(
            handle.nntp_runtime_activation().unwrap().generation == 2,
            "an unchanged active state must not rebuild"
        );
        config.write().await.servers.clear();
        assert!(service.set_active(42, false).await.is_err());
        assert!(
            db.load_config().unwrap().servers[0].active,
            "missing runtime entry must not mutate persistence"
        );
        assert!(service.set_active(999, true).await.is_err());
        drop(service);
        handle.shutdown().await.unwrap();
        pipeline.await.unwrap();
    }

    #[tokio::test]
    async fn a_scheduled_provider_speed_limit_is_saved_and_put_in_force() {
        let db = Database::open_in_memory().unwrap();
        let provider = server(42);
        db.insert_server(&provider).unwrap();
        let config = Arc::new(RwLock::new(db.load_config().unwrap()));

        let temp = tempfile::tempdir().unwrap();
        let (mut runtime, _, _) = crate::pipeline::tests::new_direct_pipeline(&temp).await;
        let state = crate::pipeline::test_support::shared_state(&runtime);
        let handle = SchedulerHandle::new(
            crate::pipeline::test_support::event_tx(&runtime),
            state.clone(),
        );
        handle.set_server_transfer_policy(Arc::new(
            crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                db.clone(),
                &config.read().await.servers,
            )
            .unwrap(),
        ));
        handle.set_proxy_runtime(
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap(),
        );
        let pipeline = tokio::spawn(async move {
            let _temp = temp;
            runtime.run().await;
        });
        let service = crate::servers::service::ServersService::new(
            db.clone(),
            config.clone(),
            handle.clone(),
        );
        service.set_server_speed_limit(42, 2_000_000).await.unwrap();
        assert_eq!(handle.nntp_runtime_activation().unwrap().generation, 1);
        assert_eq!(
            db.load_config().unwrap().servers[0].max_download_speed,
            2_000_000
        );
        assert_eq!(config.read().await.servers[0].max_download_speed, 2_000_000);
        // The same value again changes nothing.
        service.set_server_speed_limit(42, 2_000_000).await.unwrap();
        assert_eq!(handle.nntp_runtime_activation().unwrap().generation, 1);
        // 0 removes the limit.
        service.set_server_speed_limit(42, 0).await.unwrap();
        assert_eq!(handle.nntp_runtime_activation().unwrap().generation, 2);
        assert_eq!(db.load_config().unwrap().servers[0].max_download_speed, 0);
        assert!(service.set_server_speed_limit(999, 1).await.is_err());
        drop(service);
        handle.shutdown().await.unwrap();
        pipeline.await.unwrap();
    }

    #[tokio::test]
    async fn a_scheduled_egress_speed_limit_whose_reload_fails_is_put_back_and_retried() {
        fn raw(db: &Database, sql: &'static str) {
            let store = db.datastore();
            db.run_sql_blocking(async move {
                SqlRuntime::run_in_transaction(&store, crate::persistence::WriteLabel::Test, |tx| {
                    Box::pin(async move {
                        tx.execute(sql, &[]).await?;
                        Ok(())
                    })
                })
                .await
            })
            .unwrap();
        }
        let speed = |db: &Database, id: u32| {
            db.list_egress_interfaces()
                .unwrap()
                .into_iter()
                .find(|egress| egress.id == id)
                .unwrap()
                .download_bps
        };

        let db = Database::open_in_memory().unwrap();
        let egress = db
            .create_egress_interface(&crate::proxies::EgressInterface {
                id: 0,
                name: "second line".into(),
                binding: crate::proxies::EgressBinding::SourceAddress {
                    address: "192.0.2.1".parse().unwrap(),
                },
                enabled: true,
                download_bps: None,
                upload_bps: None,
                quota: Default::default(),
            })
            .unwrap()
            .id;
        let config = Arc::new(RwLock::new(db.load_config().unwrap()));

        let (events, _) = broadcast::channel(1);
        let handle = SchedulerHandle::new(
            events,
            SharedPipelineState::new(PipelineMetrics::new(), vec![]),
        );
        handle.set_proxy_runtime(
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap(),
        );
        let service = crate::servers::service::ServersService::new(db.clone(), config, handle);

        // A stored route that cannot be read makes the reload fail.
        raw(
            &db,
            "INSERT INTO proxy_routes (consumer, policy) VALUES ('server:9', 'not a route')",
        );
        assert!(
            service
                .set_egress_speed_limit(egress, Some(5_000))
                .await
                .is_err()
        );
        assert_eq!(speed(&db, egress), None);

        raw(&db, "DELETE FROM proxy_routes WHERE consumer = 'server:9'");
        service
            .set_egress_speed_limit(egress, Some(5_000))
            .await
            .unwrap();
        assert_eq!(speed(&db, egress), Some(5_000));
    }

    #[test]
    fn deleting_server_removes_only_its_schedules() {
        use crate::bandwidth::{ScheduleAction, ScheduleEntry, SpeedLimitChange, SpeedTarget};
        let db = Database::open_in_memory().unwrap();
        for id in [42, 43] {
            db.insert_server(&server(id)).unwrap();
        }
        let rules: Vec<_> = [42, 43]
            .into_iter()
            .map(|server_id| ScheduleEntry {
                id: format!("provider-{server_id}"),
                enabled: true,
                label: String::new(),
                days: vec![],
                time: "08:00".into(),
                times: vec![],
                every_hour_at_minute: None,
                action: ScheduleAction::SetServerActive {
                    server_id,
                    active: false,
                },
            })
            .collect();
        let speeds = |limits: &[(SpeedTarget, u64)]| ScheduleEntry {
            id: "speeds".into(),
            enabled: true,
            label: String::new(),
            days: vec![],
            time: "09:00".into(),
            times: vec![],
            every_hour_at_minute: None,
            action: ScheduleAction::SpeedLimit {
                limits: limits
                    .iter()
                    .map(|&(target, bytes_per_sec)| SpeedLimitChange {
                        target,
                        bytes_per_sec: Some(bytes_per_sec),
                        upload_bytes_per_sec: None,
                    })
                    .collect(),
            },
        };
        let mut saved = rules.clone();
        saved.push(speeds(&[
            (SpeedTarget::Global, 1_000),
            (SpeedTarget::Server(42), 2_000),
            (SpeedTarget::Server(43), 3_000),
        ]));
        db.save_schedules(&saved).unwrap();
        assert!(db.delete_server(42).unwrap());
        let mut kept = rules[1..].to_vec();
        kept.push(speeds(&[
            (SpeedTarget::Global, 1_000),
            (SpeedTarget::Server(43), 3_000),
        ]));
        assert_eq!(db.list_schedules().unwrap(), kept);
        db.save_schedules(&rules[1..]).unwrap();
        assert_eq!(db.load_config().unwrap().servers[0].id, 43);
        assert!(db.save_schedules(&rules).is_err());
        assert_eq!(db.list_schedules().unwrap(), rules[1..]);
    }

    // With posting off no server has a posting route or may be posted to,
    // whatever is saved. With it on, only a server the operator allowed
    // does, on the route saved for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn posting_follows_the_switch_and_each_servers_allow() {
        use crate::servers::persistence::PostingRouteChange;
        let db = Database::open_in_memory().unwrap();
        let direct = crate::proxies::RoutingPolicy {
            allow_direct: true,
            dns_profile_id: Some(crate::proxies::SYSTEM_DNS_PROFILE_ID),
            ..Default::default()
        };
        let mut allowed = server(1);
        allowed.posting_allowed = true;
        let servers = [allowed, server(2)];
        for server in &servers {
            db.insert_server_with_routing(server, None, &PostingRouteChange::Save(direct.clone()))
                .unwrap();
        }
        let proxies =
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap();
        let registry = weaver_nntp::transfer::ServerTransferRegistry::new();
        let profile = weaver_nntp::connection::NntpBufferProfile::adaptive(1 << 30, 4);
        let posting = |enabled| {
            nntp_server_pool_configs(&servers, enabled, &proxies, &registry, profile)
                .unwrap()
                .iter()
                .map(|pool| {
                    (
                        pool.stable_id.0,
                        pool.posting_allowed,
                        pool.post_dialer.is_some(),
                    )
                })
                .collect::<Vec<_>>()
        };

        assert_eq!(posting(false), vec![(1, false, false), (2, false, false)]);
        assert_eq!(posting(true), vec![(1, true, true), (2, false, false)]);
    }

    // A posting route that cannot be built leaves its server unposted, with
    // no posting dialer and no fall back to the download route; a server
    // with no posting route posts on its download route; and no route is
    // built for a server that is not posted to.
    #[test]
    fn a_posting_route_that_fails_leaves_its_server_unposted() {
        let failed = post_route(true, 7, || Err::<Option<u8>, _>("dial refused".to_string()));
        assert_eq!(failed, (false, None));
        assert_eq!(
            post_route(true, 7, || Ok::<_, String>(None::<u8>)),
            (true, None)
        );
        assert_eq!(
            post_route(true, 7, || Ok::<_, String>(Some(1u8))),
            (true, Some(1))
        );
        let not_posted = post_route(false, 7, || -> Result<Option<u8>, String> {
            panic!("no route is built for a server not posted to")
        });
        assert_eq!(not_posted, (false, None));
    }

    // A list past the limit is refused in words, never a panic; fifty of
    // it build their pool.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_server_list_past_the_limit_builds_no_pool() {
        let sixty: Vec<crate::servers::ServerConfig> = (1..=60u32)
            .map(|id| {
                weaver_json::from_value(weaver_json::json!({
                    "id": id, "host": format!("news-{id}.example.test"), "port": 119,
                    "tls": false, "connections": 1, "active": id.is_multiple_of(2)
                }))
                .unwrap()
            })
            .collect();
        let fifty = &sixty[..weaver_nntp::MAX_PROVIDERS];
        let db = Database::open_in_memory().unwrap();
        for server in fifty {
            db.insert_server(server).unwrap();
        }
        let proxies =
            crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current())
                .unwrap();
        let registry = weaver_nntp::transfer::ServerTransferRegistry::new();
        let profile = weaver_nntp::connection::NntpBufferProfile::adaptive(1 << 30, 100);

        let Err(refused) = nntp_server_pool_configs(&sixty, false, &proxies, &registry, profile)
        else {
            panic!("a list past the limit builds no pool");
        };
        assert_eq!(
            refused.to_string(),
            "60 servers are stored and Weaver takes at most 50; delete 10 of them"
        );

        let servers = nntp_server_pool_configs(fifty, false, &proxies, &registry, profile).unwrap();
        let client = nntp_client(servers).unwrap();
        // The pool holds the enabled servers of the list.
        assert_eq!(client.pool().server_count(), 25);
    }
}
