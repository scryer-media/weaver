// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use weaver_server_core::auth::api_keys::AuthApiKeysQueries;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::post_processing::callbacks::PostProcessingCallbacksQueries;
use weaver_server_core::settings::SettingsSchedulesQueries;
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
use weaver_server_core::settings::queries::SettingsQueries;

use tokio::sync::{RwLock, broadcast};
use tracing::{debug, error, info, warn};

use crate::desktop_proof::ProofSecret;
use crate::{heartbeat, http, restart, shutdown, usage, wiring};
use weaver_server_core::events::model::PipelineEvent;
use weaver_server_core::runtime::shutdown_steps::{
    bounded_shutdown_step, waited_shutdown_step, waited_shutdown_write,
};
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::settings::{Config, SharedConfig};
use weaver_server_core::{Database, Pipeline, SchedulerHandle};
use weaver_server_disk::store::Location;

#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one thing the server is started with"
)]
pub(crate) async fn run(
    config: Config,
    db: Database,
    restore_locator_dir: PathBuf,
    port: u16,
    base_url: &str,
    log_ring_buffer: weaver_server_core::runtime::log_buffer::LogRingBuffer,
    seeded_probe_latencies: Vec<(u32, std::time::Duration)>,
    desktop_secret: Option<ProofSecret>,
) -> Result<ServeStop, Box<dyn std::error::Error>> {
    let started_at = std::time::Instant::now();
    #[cfg(target_os = "android")]
    crate::android_host::start();
    // Listed before any script starts, and removed once the port is ours.
    let left_over_script_dirs = {
        let data_dir = PathBuf::from(&config.data_dir);
        tokio::task::spawn_blocking(move || {
            weaver_server_core::post_processing::confinement::left_over_temp_dirs(&data_dir)
        })
        .await?
    };
    let mut security = RuntimeSecurityConfig::from_env()?;
    // Transitional, removed in 0.9.1: an install upgraded from a pre-0.9 data
    // directory stored no bind address because it never had to — the default
    // was network-wide. Writing that address down here, before the settlement
    // below reads it, is what keeps such an install reachable on this very
    // boot instead of narrowing it to loopback without a word. Delete this
    // block, `weaver_server_core::upgrade_compat`, and its `mod` line together.
    if let Err(error) = weaver_server_core::upgrade_compat::apply_pre_0_9_bind_compat_shim(
        &db,
        db.pre_migration_schema_version(),
        std::env::var(weaver_server_core::security::ENV_HTTP_BIND_ADDRESS)
            .ok()
            .as_deref(),
    ) {
        // A compatibility default is not worth the process: an install that
        // cannot record it still starts, on loopback, with the reason logged.
        warn!(%error, "could not preserve the pre-0.9 network-wide bind address");
    }
    // The environment answers first, but a desktop or service install has no
    // convenient environment to edit, so the stored settings are what the UI
    // (and the first-run wizard) write. Settled here because this is the first
    // point the database is readable. Both settlements are infallible by
    // design: a bad stored bind address falls back to loopback and a bad
    // stored trust list falls back to trusting nothing — a stored value must
    // never cost the operator the process that edits it.
    security.apply_stored_bind_address(
        db.get_setting(weaver_server_core::security::SETTING_HTTP_BIND_ADDRESS)?
            .as_deref(),
    );
    let stored_mode = db.get_setting(weaver_server_core::security::SETTING_ACCESS_MODE)?;
    let stored_revision =
        db.get_setting(weaver_server_core::security::SETTING_SECURITY_POLICY_REVISION)?;
    let unconfigured_new_install = db.pre_migration_schema_version().is_none()
        || (db
            .get_setting(weaver_server_core::security::SETTING_INSTALL_GENERATION)?
            .as_deref()
            .and_then(weaver_server_core::security::InstallGeneration::from_stored)
            == Some(weaver_server_core::security::InstallGeneration::Authenticated)
            && stored_revision.is_none()
            && stored_mode.is_none());
    security.apply_stored_access_policy_revision(
        stored_mode.as_deref(),
        stored_revision.as_deref(),
        !unconfigured_new_install || security.trust_env_pinned,
    );
    security.apply_stored_trust(
        db.get_setting(weaver_server_core::security::SETTING_ACCESS_MODE)?
            .as_deref(),
        db.get_setting(weaver_server_core::security::SETTING_TRUSTED_NETWORKS)?
            .as_deref(),
    );
    security.apply_stored_proxies(
        db.get_setting(weaver_server_core::security::SETTING_TRUSTED_PROXIES)?
            .as_deref(),
    );
    security.apply_stored_mcp_enabled(
        db.get_setting(weaver_server_core::security::SETTING_MCP_ENABLED)?
            .as_deref(),
    );
    #[cfg(target_os = "android")]
    crate::android_host::open_device_session(&mut security);
    security.apply_stored_other_devices(
        db.get_setting(weaver_server_core::security::SETTING_OTHER_DEVICES)?
            .as_deref(),
    );
    security.listen_for_other_devices();
    if let Some(reason) = &security.bind_fallback {
        warn!(
            reason = reason.to_string().as_str(),
            "stored bind address could not be honored"
        );
    }
    crate::bootstrap::bootstrap_login_if_needed(&db).await?;
    if security.authenticated_access_mode() {
        let has_credentials = db.get_auth_credentials()?.is_some();
        let explicit_recovery =
            std::env::var("WEAVER_RESET_LOGIN").is_ok_and(|value| value == "1" || value == "true");
        if !has_credentials && (unconfigured_new_install || explicit_recovery) {
            db.mark_initial_setup_pending()?;
        } else if !has_credentials {
            prepare_credentialless_legacy_migration(&db, security.access_mode_env_pinned())?;
        } else {
            // Bootstrap can complete a previously pending wizard. Clear its
            // eligibility before serving so later credential damage cannot
            // accidentally reopen first-run setup.
            db.delete_setting(weaver_server_core::auth::repository::SETUP_PENDING_SETTING_KEY)?;
            db.mark_initial_setup_completed(jiff::Timestamp::now().as_second())?;
            db.set_setting(
                weaver_server_core::security::SETTING_SECURITY_POLICY_REVISION,
                weaver_server_core::security::PolicyRevision::Authenticated.as_str(),
            )?;
        }
    } else {
        db.set_setting(
            weaver_server_core::security::SETTING_SECURITY_POLICY_REVISION,
            weaver_server_core::security::PolicyRevision::Legacy.as_str(),
        )?;
        security.mark_security_configured();
    }
    if security.has_trusted_cidrs() && !security.authenticated_access_mode() {
        warn!(
            trusted_cidrs = ?security.trusted_cidrs(),
            "trusted-network clients receive loginless full administrative browser access"
        );
    }
    let data_dir = PathBuf::from(&config.data_dir);
    let intermediate_dir = Location::from_text(&config.intermediate_dir());
    let complete_dir = Location::from_text(&config.complete_dir());

    // Normalize: ensure leading slash, strip trailing slashes.
    let base_url = format!("/{}", base_url.trim_matches('/'));
    let base_url = if base_url == "/" {
        String::new()
    } else {
        base_url
    };

    let (profile, late_classification) =
        weaver_server_core::runtime::detect_startup_profile(&Location::local(&data_dir)).await;
    let wiring::RuntimeContext { profile, backlog } = wiring::build_runtime_context(profile);
    let system_profile = Arc::new(std::sync::RwLock::new(profile.clone()));

    // Build the NNTP client from capability values validated when servers were saved.
    let policy_db = db.clone();
    let policy_servers = config.servers.clone();
    let server_transfer_policy = Arc::new(
        tokio::task::spawn_blocking(move || {
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry::new(
                policy_db,
                &policy_servers,
            )
        })
        .await??,
    );
    let server_transfer_maintenance = server_transfer_policy.spawn_maintenance();
    let quota_events = weaver_server_core::post_processing::quota_events::spawn_quota_events(
        &server_transfer_policy,
        db.clone(),
        weaver_server_core::post_processing::quota_events::QuotaEventDirs {
            data: data_dir.clone(),
            intermediate: PathBuf::from(intermediate_dir.to_string()),
            complete: PathBuf::from(complete_dir.to_string()),
        },
    );
    let proxy_db = db.clone();
    let runtime_handle = tokio::runtime::Handle::current();
    let proxy_policy = Arc::clone(&server_transfer_policy);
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
    proxies.set_allow_private_network(security.rss_allow_private_network);
    // Before anything raises an event, so that none goes by unsent.
    let webhooks = {
        let (db, proxies) = (db.clone(), proxies.clone());
        tokio::task::spawn_blocking(move || {
            weaver_server_api::webhooks::WebhookService::start(db, proxies)
        })
        .await??
    };
    let route_events = proxies.network.route_health().map(|health| {
        weaver_server_core::post_processing::route_events::spawn_route_events(
            &health,
            db.clone(),
            weaver_server_core::post_processing::quota_events::QuotaEventDirs {
                data: data_dir.clone(),
                intermediate: PathBuf::from(intermediate_dir.to_string()),
                complete: PathBuf::from(complete_dir.to_string()),
            },
        )
    });
    let nntp = wiring::build_nntp_client(&config, &profile, &server_transfer_policy, &proxies)?;
    let total_connections: usize = config
        .servers
        .iter()
        .filter(|server| server.active)
        .map(|server| server.connections as usize)
        .sum();

    // Wrap config for shared runtime access.
    let shared_config: SharedConfig = Arc::new(RwLock::new(config));

    // Set up events and shared control-plane state.
    let (event_tx, _) = broadcast::channel::<PipelineEvent>(1024);
    let metrics = weaver_server_core::PipelineMetrics::new();
    // SharedPipelineState starts empty; initial_history is published below after recovery.
    let shared_state = weaver_server_core::SharedPipelineState::new(metrics, vec![]);
    let handle = SchedulerHandle::new(event_tx.clone(), shared_state.clone());
    let pipeline_state = shared_state.clone();
    handle.set_server_transfer_policy(Arc::clone(&server_transfer_policy));
    handle.set_proxy_runtime(proxies.clone());
    handle.set_nntp_pool(Arc::clone(nntp.pool()));
    // A server seeded at startup was measured the same way the server form
    // measures one, so its lanes can open at a depth that suits the distance.
    for (server_id, latency) in seeded_probe_latencies {
        handle.note_server_probe_latency(server_id, latency);
    }

    // Whether this run has torrents at all: yes unless the variable turns
    // them off, read here once and handed down. Nothing below reads the
    // environment for it.
    let torrent_availability = weaver_server_core::torrents::TorrentAvailability::of_env_value(
        std::env::var(weaver_server_core::torrents::TORRENTS_ENV)
            .ok()
            .as_deref(),
    );
    let recovered_state = weaver_server_core::operations::recover_server_state_with(
        &db,
        &data_dir,
        &intermediate_dir,
        torrent_availability,
    )
    .await?;
    let initial_history = recovered_state.initial_history;
    let to_restore = recovered_state.to_restore;
    let mut initial_holds = recovered_state.initial_holds;
    // The device's hold is in force before the first job runs.
    if crate::android_host::off_wifi() {
        initial_holds.hold(weaver_server_core::jobs::handle::Hold::wifi());
    }
    let after_boot = recovered_state.after_boot;
    let crashed = recovered_state.crashed;
    let crashed_torrents = recovered_state.crashed_torrents;

    // Publish recovered history to shared state so the API has data immediately.
    shared_state.load_history(initial_history.clone());

    let rss = weaver_server_api::RssService::new(handle.clone(), shared_config.clone(), db.clone());
    let watch_folder = weaver_server_core::watch_folder::WatchFolderService::new(
        db.clone(),
        handle.clone(),
        shared_config.clone(),
    );
    let backup = weaver_server_api::BackupService::new(
        handle.clone(),
        shared_config.clone(),
        db.clone(),
        rss.clone(),
        restore_locator_dir.clone(),
    );
    db.set_setting("last_started_version", env!("CARGO_PKG_VERSION"))?;
    let auto_backup_scheduler = backup.start_background_auto_backup_scheduler();
    // Login and CSRF tokens are signed with a key derived from the master
    // key and the stored password hash; nothing is read for it.
    let signing_keys = weaver_server_core::auth::SigningKeys::for_database(&db)?;
    let auth_credentials = db.get_auth_credentials()?;
    let login_enabled = auth_credentials.is_some();
    if let Some(message) = security.strict_security_violation(login_enabled) {
        return Err(message.into());
    }
    if security.exposes_admin_without_login(login_enabled) {
        warn!(
            bind_address = %security.http_bind_address,
            "Weaver HTTP admin is bound beyond loopback without login protection"
        );
    }
    let login_auth_cache =
        weaver_server_core::auth::LoginAuthCache::from_credentials(auth_credentials, &signing_keys);
    let api_key_cache =
        weaver_server_core::auth::ApiKeyCache::from_rows(db.list_api_key_auth_rows()?);

    // Load schedules before preparing the runtime; replay starts afterwards.
    let shared_schedules: weaver_server_core::bandwidth::schedule::SharedSchedules = {
        let initial = db.list_schedules().unwrap_or_else(|error| {
            error!(%error, "failed to load schedules; scheduled holds are unavailable until the settings are repaired");
            Vec::new()
        });
        std::sync::Arc::new(tokio::sync::RwLock::new(initial))
    };
    let pipeline_config = shared_config.clone();

    // Spawn event persistence subscriber (records meaningful events to SQLite).
    // Keep its handle and an explicit shutdown signal so the shutdown path can
    // await its final writer-queue flush deterministically: the broadcast
    // senders outlive the pipeline (held by `handle` and its service clones),
    // so the task never sees the channel close on its own.
    let event_persistence_shutdown = Arc::new(tokio::sync::Notify::new());
    let event_persistence_task = wiring::spawn_event_persistence_task(
        event_tx.subscribe(),
        db.clone(),
        event_persistence_shutdown.clone(),
    );

    // Create and start the pipeline.
    let maintenance_complete_dir = complete_dir.clone();
    let disk_probe_dir = data_dir.clone();
    let script_runtimes_dir = data_dir.clone();
    // Opened by the disk probe task below once the probe has run or been
    // skipped. Database maintenance and the free-space samplers wait on it,
    // so their first disk work does not land on top of the probe's.
    let startup_disk_work = weaver_server_core::runtime::StartupDiskGate::closed();
    // The volumes' writer threads, one set for the process, and the one
    // keeper of their buffer limits: the pipeline and the torrent service
    // both write through them.
    let volume_writers = std::sync::Arc::new(weaver_server_core::operations::VolumeWriters::new());
    let volume_buffers = std::sync::Arc::new(weaver_server_core::operations::VolumeBuffers::new());
    let mut pipeline = Pipeline::new(
        event_tx,
        nntp,
        backlog.base_bytes,
        profile,
        data_dir,
        intermediate_dir,
        complete_dir,
        total_connections,
        backlog.pending_writes_per_file,
        initial_history,
        initial_holds,
        shared_state,
        db.clone(),
        pipeline_config,
        startup_disk_work.clone(),
        std::sync::Arc::clone(&volume_writers),
        std::sync::Arc::clone(&volume_buffers),
    )
    .await?;
    pipeline.park_crashed_jobs(crashed);

    // Queue every recovered row before HTTP or intake can observe readiness.
    // Installing the tickets remains asynchronous on the pipeline.
    enqueue_restore_tickets(&handle, to_restore).await;

    // Construction seeds the Queue globals. Replay must follow that seed so
    // accepted schedule intents cannot be overwritten by startup defaults.
    // Spawning installs the initial replay hold before the actor or intake starts.
    let (mut schedule_task, schedules_replayed) =
        weaver_server_core::bandwidth::schedule::spawn_evaluator_with_services(
            handle.clone(),
            shared_schedules.clone(),
            weaver_server_core::bandwidth::schedule::ScheduleServices {
                watch_folder: Some(watch_folder.clone()),
                rss: Some(rss.clone()),
                servers: Some(weaver_server_core::servers::service::ServersService::new(
                    db.clone(),
                    shared_config.clone(),
                    handle.clone(),
                )),
                db: Some(db.clone()),
            },
        );

    let nntp_pool = pipeline.nntp_pool();
    // The pipeline's own free-space samplers: metrics and the NZBGet status
    // read their cached readings and never stat a filesystem themselves.
    let storage_capacity = pipeline.storage_capacity();
    let _late_classification_task = wiring::settle_late_classification(
        late_classification,
        Arc::clone(&storage_capacity),
        handle.clone(),
        Some(Arc::clone(&system_profile)),
    );
    let post_processing_executor = pipeline.post_processing_executor();
    // The torrent client reads the rates it starts on once, here at the start,
    // and moves bytes before the pipeline runs: the scheduled limit and split
    // that apply now are in force by then. The rest of the first replay is
    // waited for below, once the pipeline runs.
    schedule_task.start_global_limits(&mut pipeline).await;
    // The torrent client starts with the server, on when the settings turn it
    // on, and runs on the pipeline's budget; one that cannot start leaves the
    // rest of the server running. A run without torrents builds no client:
    // nothing of theirs opens, listens or loads, the stored torrents stay as
    // they are, and an intake's torrent is refused as it is while the
    // settings turn torrents off.
    if !torrent_availability.available() {
        info!(
            variable = weaver_server_core::torrents::TORRENTS_ENV,
            "torrents are turned off in this run; remove the variable or set it to 1 to make them available"
        );
    }
    let torrents = torrent_availability
        .client(&handle, || async {
            let config = shared_config.read().await.clone();
            match weaver_server_core::torrents::service::TorrentService::for_server(
                &config,
                db.clone(),
                &proxies,
                &pipeline,
                volume_writers,
                volume_buffers,
                handle.clone(),
                crashed_torrents,
            )
            .await
            {
                Ok(torrents) => {
                    // An add that names a category Weaver does not have
                    // makes it in the server's settings.
                    torrents.make_categories_in(shared_config.clone());
                    Some(torrents)
                }
                Err(error) => {
                    error!(%error, "the torrent client did not start");
                    None
                }
            }
        })
        .await;
    // The posting service is built either way. Off, it reads one `EXISTS`
    // for the presence of jobs and runs nothing; the settings switch turns it
    // on and off.
    let posting = {
        use weaver_server_core::posting::{PostingEnv, PostingFolders, PostingService, RunMemory};
        let (enabled, intermediate, data) = {
            let config = shared_config.read().await;
            (
                config.posting.enabled,
                PathBuf::from(config.intermediate_dir()),
                PathBuf::from(&config.data_dir),
            )
        };
        let nntp_handle = handle.clone();
        let mut env = PostingEnv::new(
            intermediate,
            data,
            Arc::new(move || nntp_handle.nntp_client()),
        );
        // The folders are read from the settings at each job start, on the
        // service's blocking threads.
        let folders_config = shared_config.clone();
        env.folders = Arc::new(move || {
            let config = folders_config.blocking_read();
            PostingFolders {
                intermediate: PathBuf::from(config.intermediate_dir()),
                data: PathBuf::from(&config.data_dir),
            }
        });
        // The servers a job may choose are every configured one, active or
        // not, read from the settings at each plan and create.
        let servers_config = shared_config.clone();
        env.server_ids = Arc::new(move || {
            let config = servers_config.blocking_read();
            config.servers.iter().map(|server| server.id).collect()
        });
        env.capacity = Some(Arc::clone(&storage_capacity));
        env.reserve = pipeline.graph_budget().limits.min_free_bytes;
        env.nntp_changes = Some(handle.subscribe_nntp_clients());
        let memory_handle = handle.clone();
        let machine = Arc::clone(&system_profile);
        env.memory = Arc::new(move || {
            let in_force = memory_handle.hardware_profile_in_force();
            let machine = machine
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            RunMemory::of(
                in_force.map(|in_force| in_force.active),
                &machine,
                in_force.is_some_and(|in_force| in_force.webrtc),
            )
        });
        PostingService::start(db.clone(), env, enabled).await
    };
    // Torrent jobs are made only while torrents are on; without a torrent
    // client the service lists them and runs nothing.
    let torrent_create = {
        use weaver_server_core::torrent_create::{TorrentCreateEnv, TorrentCreateService};
        let data_config = shared_config.clone();
        let mut env = TorrentCreateEnv::new(PathBuf::from(&shared_config.read().await.data_dir));
        env.data_dir = Arc::new(move || PathBuf::from(&data_config.blocking_read().data_dir));
        env.capacity = Some(Arc::clone(&storage_capacity));
        env.activity = posting.activity();
        TorrentCreateService::start(db.clone(), env, torrents.clone()).await
    };
    #[cfg(target_os = "android")]
    crate::android_host::follow(
        handle.state().clone(),
        handle.subscribe_events(),
        torrents.clone(),
    );
    let scheduled_resume =
        weaver_server_api::ScheduledResumeCoordinator::new(db.clone(), handle.clone());

    // Bind before the schema is built so the security snapshot the GraphQL
    // context captures reflects what actually happened, including a fallback.
    // The never-brick rule: a configured address this host cannot bind —
    // a moved DHCP lease, a downed VPN interface, a restored backup from a
    // different machine — must not cost the operator the process, because the
    // UI it serves is the only reasonable place to fix the address. Loopback
    // is retried instead and the deviation is surfaced as a banner. A loopback
    // failure (the port itself is taken) remains fatal: there is nothing safer
    // left to fall back to.
    let desired_addr = SocketAddr::new(security.http_bind_address, port);
    let listener = match tokio::net::TcpListener::bind(desired_addr).await {
        Ok(listener) => listener,
        // Raw, non-canonical loopback check on purpose: a configured
        // `::ffff:127.0.0.1` that this host cannot bind should degrade to plain
        // loopback, which canonicalizing here would turn into a fatal start.
        Err(error) if !security.http_bind_address.is_loopback() => {
            let fallback_addr = SocketAddr::new(security.fallback_bind_address(), port);
            warn!(
                %desired_addr,
                %error,
                %fallback_addr,
                "configured bind address is not usable on this host; falling back to loopback"
            );
            security.note_bind_fallback(weaver_server_core::security::BindFallback::Unusable {
                desired: desired_addr,
                error: std::sync::Arc::new(error),
                fallback: fallback_addr,
            });
            tokio::net::TcpListener::bind(fallback_addr)
                .await
                .map_err(|fallback_error| {
                    format!(
                        "failed to bind {fallback_addr} after {desired_addr} failed: \
                         {fallback_error} — is another process using this port?"
                    )
                })?
        }
        Err(error) => {
            return Err(format!(
                "failed to bind to {desired_addr}: {error} — is another process using this port?"
            )
            .into());
        }
    };
    tokio::task::spawn_blocking(move || {
        for directory in left_over_script_dirs {
            weaver_server_core::post_processing::confinement::remove_temp_dir(&directory);
        }
    });
    // Scripts run on this host and call back on the address that was actually
    // bound. An address that means "every interface" is not one to connect
    // to, so loopback stands in for it.
    match listener.local_addr() {
        Ok(bound) => db.set_script_api_url(script_api_url(bound, &base_url)),
        Err(error) => warn!(%error, "could not read the bound address; scripts cannot call back"),
    }
    // The toolchains scripts run on are known before any script starts.
    let script_runtimes = {
        let (data_dir, db, proxies) = (script_runtimes_dir, db.clone(), proxies.clone());
        tokio::task::spawn_blocking(move || {
            weaver_server_core::script_runtime_source::open_for_scripts(&data_dir, &db, proxies)
        })
        .await??
    };
    // Scheduled scripts start only once the callback address is installed: the
    // evaluator's first tick launches startup jobs, and a job launched before
    // this point would run without its API address and token.
    weaver_server_core::post_processing::scheduler::spawn_script_evaluator(
        db.clone(),
        shared_config.clone(),
    );
    // The operator's rules judge the queue, the torrents and the uploads, all
    // of which are there by now. A rule may start a script, so they too wait
    // for the callback address.
    let rules = weaver_server_rules_jobs::RulesServer::start(
        db.clone(),
        handle.clone(),
        torrents.clone(),
        Some(weaver_server_rules_jobs::Uploads {
            posting: posting.clone(),
            creator: Some(torrent_create.clone()),
        }),
        Some(rss.clone()),
        shared_config.clone(),
    )
    .await?;
    let update_check =
        weaver_server_core::update_check::UpdateCheckService::new(db.clone(), proxies.clone());
    // Linked VPN provider accounts. Nothing is contacted until an account
    // is linked.
    let vpn_accounts = weaver_server_core::vpn_accounts::VpnAccountsService::for_server(
        db.clone(),
        proxies.clone(),
        handle.clone(),
        shared_config.clone(),
    );

    // The in-application upgrade. The installation is classified once, here,
    // from the running process: an install someone else manages (a container, a
    // package manager, a Windows service) is refused from this point on, and
    // nothing the API is told can change that verdict.
    let application_upgrade =
        weaver_server_core::application_upgrade::ApplicationUpgradeService::new(
            db.clone(),
            update_check.clone(),
            &restore_locator_dir,
            weaver_server_core::application_upgrade::collect_installation_assessment(),
            weaver_server_core::runtime::restart::resolvable_executable(),
            proxies.clone(),
        );
    // An upgrade that promoted before this boot is settled now, before anything
    // serves: the journal is the only record that survives the restart, and
    // whether this is the expected build is only knowable from this process.
    match application_upgrade.finalize_journal() {
        Ok(awaiting_reboot) => {
            for run_id in awaiting_reboot {
                warn!(
                    run_id,
                    "application upgrade is waiting for a reboot to finish"
                );
            }
        }
        Err(error) => warn!(%error, "could not settle the application-upgrade journal"),
    }
    // TLS for the upgrade download, and fresher Sigstore trust roots than the
    // build's embedded snapshot. The refresh is detached: it talks to the
    // network, and an upgrade must stay installable when that fails. With
    // release checks turned off no upgrade can ever start, so the refresh is
    // not started either: the opt-out means no upgrade traffic at all. On
    // Android Weaver never upgrades itself, so it is not started there.
    weaver_server_core::application_upgrade::install_default_rustls_provider();
    if update_check.enabled() && !cfg!(target_os = "android") {
        weaver_server_core::application_upgrade::spawn_sigstore_trust_root_priming(proxies.clone());
    }

    // Data used per day starts from the totals as they stand now, before any
    // download moves them.
    let usage_recorder = Arc::new(weaver_server_core::operations::UsageRecorder::new());
    let usage_sources = usage::UsageSources {
        handle: handle.clone(),
        transfer_policy: Arc::clone(&server_transfer_policy),
        torrents: torrents.clone(),
    };
    usage::prime(&usage_recorder, &usage_sources, &db).await;

    // Build the GraphQL schema now that the live NNTP pool exists (for server-health metrics).
    let appearance = {
        let db = db.clone();
        tokio::task::spawn_blocking(move || {
            weaver_server_api::settings::appearance::AppearanceStore::load(&db)
        })
        .await??
    };
    let dismissed_confirmations = {
        let db = db.clone();
        tokio::task::spawn_blocking(move || {
            weaver_server_api::settings::confirmations::DismissedConfirmations::load(&db)
        })
        .await??
    };
    let schema = weaver_server_api::context::build_schema_with_backup(
        weaver_server_api::SchemaContext {
            handle: handle.clone(),
            pipeline_state: pipeline_state.clone(),
            scheduled_resume: scheduled_resume.clone(),
            config: shared_config.clone(),
            db: db.clone(),
            server_transfer_policy: Arc::clone(&server_transfer_policy),
            appearance,
            dismissed_confirmations,
            auth_cache: login_auth_cache.clone(),
            api_key_cache: api_key_cache.clone(),
            security: security.clone(),
            rss: rss.clone(),
            watch_folder: watch_folder.clone(),
            update_check: update_check.clone(),
            application_upgrade: application_upgrade.clone(),
            schedules: shared_schedules.clone(),
            log_buffer: log_ring_buffer.clone(),
            system_runtime: weaver_server_api::SystemRuntimeContext {
                profile: Arc::clone(&system_profile),
                started_at,
            },
            nntp_pool: Some(nntp_pool.clone()),
            spawn_history_delete_worker: true,
            post_processing_executor: Some(post_processing_executor.clone()),
            torrents: torrents.clone(),
            torrent_availability,
            usage_recorder: Some(Arc::clone(&usage_recorder)),
            vpn_accounts: Some(vpn_accounts.clone()),
            script_runtimes: Some(script_runtimes.clone()),
            posting: Some(posting.clone()),
            torrent_create: Some(torrent_create.clone()),
            rules: Some(Arc::clone(rules.rules())),
            oidc_sign_in: Some(weaver_server_core::auth::oidc_sign_in::OidcSignIn::routed(
                proxies.clone(),
            )),
            webhooks: Some(Arc::new(webhooks)),
        },
        backup.clone(),
    )?;

    let metrics_exporter = http::PrometheusMetricsExporter::new(
        handle.clone(),
        db.clone(),
        nntp_pool,
        Arc::clone(&server_transfer_policy),
        shared_config.clone(),
    )
    .with_schedules(shared_schedules)
    .with_torrents(torrents.clone());

    let mut pipeline_task = tokio::spawn(async move {
        pipeline.run().await;
    });
    scheduled_resume.recover().await?;

    // Intake pollers must not race the first PauseAll replay. The pipeline is
    // running now, so every initial hold finishes before intake starts, including
    // disabling servers that must not accept the first recovered download.
    match schedules_replayed.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => warn!(%error, "initial schedule replay failed; evaluator will retry"),
        Err(error) => error!(%error, "schedule evaluator stopped before initial replay"),
    }
    let rss_task = rss.start_background_loop();
    // The signed I2P starter list is updated on the update check's schedule.
    let starter_lists_task =
        weaver_server_core::i2p_starter::StarterListService::new(proxies.clone())
            .start_background_loop(update_check.ticks());
    // Browsers reach I2P sites through a port of its own while that is on.
    let i2p_browsing_task = tokio::spawn(
        Arc::clone(&proxies.network)
            .serve_i2p_browsing(http::BrowsingAccess::new(security.clone())),
    );
    let update_check_task = update_check.start_background_loop(Some(script_runtimes));
    let vpn_accounts_task = vpn_accounts.start_background_loop();
    watch_folder.reconcile_from_config().await?;
    let metrics_history_task = shutdown::spawn_metrics_history_task(handle.clone(), db.clone());
    let usage_history_task = usage::spawn_usage_history_task(
        Arc::clone(&usage_recorder),
        usage_sources.clone(),
        db.clone(),
    );
    let heartbeat_task = heartbeat::spawn_heartbeat_task();
    let maintenance_task = weaver_server_core::operations::spawn_maintenance_worker(
        db.clone(),
        maintenance_complete_dir,
        handle.clone(),
        shared_config.clone(),
        startup_disk_work.clone(),
        posting.clone(),
        Arc::clone(rules.rules()),
    );

    // The UI's restart button reaches the serve loop through this handle; the
    // loop owns when the process is actually safe to replace.
    let restart_controller = weaver_server_core::runtime::restart::RestartController::new();
    // The upgrade reaches the same loop: a portable promotion restarts in place,
    // a Windows handoff exits so the helper can replace these files, and a macOS
    // bundle upgrade exits with the code that asks the wrapper to relaunch.
    application_upgrade
        .set_restart_controller(restart_controller.clone())
        .await;

    // Run HTTP server on the listener bound above.
    let server_runtime = http::ServerRuntime {
        schema,
        handle: handle.clone(),
        pipeline_state,
        scheduled_resume,
        db: db.clone(),
        auth_cache: login_auth_cache,
        api_key_cache,
        backup: backup.clone(),
        rss: rss.clone(),
        watch_folder: watch_folder.clone(),
        metrics_exporter,
        config: shared_config.clone(),
        http_metrics: http::HttpMetricsHandle::new(base_url.clone()),
        base_url,
        security,
        disk_space: storage_capacity,
        restart: restart_controller.clone(),
        torrents: torrents.clone(),
        torrent_create: Some(torrent_create.clone()),
        torrent_availability,
        log_buffer: log_ring_buffer,
        desktop_secret,
    };
    let mut server_task = tokio::spawn(http::run_server(server_runtime, listener));
    // Start-up housekeeping nothing serving a request waits on runs once the
    // server answers.
    let _after_boot_task = {
        let housekeeping = after_boot.spawn();
        let (torrents, rss) = (torrents.clone(), rss.clone());
        tokio::spawn(async move {
            // A cross-seed that found nothing alike waits for the files of
            // every torrent here to be indexed.
            if housekeeping.await.is_ok() {
                if let Some(torrents) = &torrents {
                    torrents.files_indexed();
                }
                rss.files_indexed();
            }
        })
    };

    // The disk measurement affects extraction admission only, so take it
    // after HTTP startup and apply the result to the live tuner without
    // interrupting downloads or post-processing already in flight. It is
    // stored and reused for a week, so most starts read a file instead.
    let _disk_probe_task = {
        let handle = handle.clone();
        let system_profile = Arc::clone(&system_profile);
        let probe_dir = Location::local(disk_probe_dir);
        // Opens the gate however this task ends, a failed probe included,
        // so nothing waits on it forever.
        let opener = weaver_server_core::runtime::StartupDiskGateOpener::new(startup_disk_work);
        tokio::spawn(async move {
            let measurement = match tokio::task::spawn_blocking(move || {
                weaver_server_core::runtime::startup_disk_measurement(&probe_dir)
            })
            .await
            {
                Ok(measurement) => measurement,
                Err(error) => {
                    warn!(error = %error, "disk probe task failed; using fallback IOPS");
                    weaver_server_core::runtime::DiskMeasurement {
                        random_read_iops: 10_000.0,
                    }
                }
            };
            drop(opener);
            match handle
                .update_random_read_iops(measurement.random_read_iops)
                .await
            {
                Ok(()) => {
                    let mut profile = system_profile
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    profile.disk.random_read_iops = measurement.random_read_iops;
                }
                Err(error) => {
                    warn!(error = %error, "failed to apply startup disk measurement");
                }
            }
        })
    };

    match weaver_server_core::ingest::reconcile_semantic_promotions(&db, &handle).await {
        Ok(count) if count > 0 => info!(count, "recovered semantic promotion claims"),
        Ok(_) => {}
        Err(error) => error!(error = %error, "failed to reconcile semantic promotion claims"),
    }
    match weaver_server_core::ingest::reconcile_duplicate_fingerprint_backfill(&db, 4).await {
        Ok(report) if report.scanned > 0 || report.skipped > 0 => info!(
            scanned = report.scanned,
            backfilled = report.backfilled,
            skipped = report.skipped,
            completed = report.completed,
            "ran bounded duplicate fingerprint backfill"
        ),
        Ok(_) => {}
        Err(error) => error!(error = %error, "failed to run duplicate fingerprint backfill"),
    }
    let semantic_promotion_task = {
        let db = db.clone();
        let handle = handle.clone();
        tokio::spawn(async move {
            let mut delay = std::time::Duration::from_secs(2);
            loop {
                tokio::time::sleep(delay).await;
                match weaver_server_core::ingest::reconcile_semantic_promotions(&db, &handle).await
                {
                    Ok(count) if count > 0 => delay = std::time::Duration::from_millis(100),
                    Ok(_) => delay = std::time::Duration::from_secs(2),
                    Err(error) => {
                        error!(error = %error, "semantic promotion worker retrying after failure");
                        delay = std::time::Duration::from_secs(5);
                    }
                }
            }
        })
    };

    // Both ways out of a healthy process run the same teardown; only what
    // happens after it differs, so the arms settle an intent instead of each
    // spelling the sequence out.
    let stop = tokio::select! {
        _ = shutdown::wait_for_shutdown() => ServeStop::Signal,
        action = restart_controller.requested() => ServeStop::from(action),
        result = &mut pipeline_task => {
            auto_backup_scheduler.abort();
            bounded_shutdown_step("automatic backup scheduler", auto_backup_scheduler).await;
            tokio::join!(
                waited_shutdown_write("backup in progress", backup.shutdown()),
                waited_shutdown_write("schedule actions", schedule_task.shutdown()),
            );
            stop_rules(&rules).await;
            stop_reruns(&post_processing_executor).await;
            stop_posting(&posting).await;
            stop_torrent_create(&torrent_create).await;
            stop_torrents(torrents.as_ref()).await;
            // A route the shutdown takes down is not down.
            if let Some(task) = &route_events {
                task.abort();
            }
            bounded_shutdown_step("proxies", proxies.stop_all()).await;
            let error = shutdown::pipeline_exit_error(result);
            finalize_event_persistence(event_persistence_task, &event_persistence_shutdown).await;
            server_task.abort();
            rss_task.abort();
            bounded_shutdown_step("watch folder", watch_folder.stop()).await;
            metrics_history_task.abort();
            usage_history_task.abort();
            heartbeat_task.abort();
            maintenance_task.abort();
            update_check_task.abort();
            starter_lists_task.abort();
            i2p_browsing_task.abort();
            vpn_accounts_task.abort();
            semantic_promotion_task.abort();
            server_transfer_maintenance.abort();
            quota_events.abort();
            waited_shutdown_write(
                "server download usage flush",
                wiring::flush_server_transfer_usage(
                    Arc::clone(&server_transfer_policy),
                    "serve pipeline exit",
                ),
            )
            .await;
            usage::record_and_flush(&usage_recorder, &usage_sources, &db).await;
            return Err(error.into());
        }
        result = &mut server_task => {
            auto_backup_scheduler.abort();
            bounded_shutdown_step("automatic backup scheduler", auto_backup_scheduler).await;
            tokio::join!(
                waited_shutdown_write("backup in progress", backup.shutdown()),
                waited_shutdown_write("schedule actions", schedule_task.shutdown()),
            );
            // The pipeline learns it is stopping before the network goes:
            // a batch torn down by the shutdown is then not read as the
            // server failing it. The torrent client stops first, before the
            // routes it rides go away. The pipeline's flag setting waits on
            // nothing, so it has no bound.
            stop_rules(&rules).await;
            stop_reruns(&post_processing_executor).await;
            stop_posting(&posting).await;
            stop_torrent_create(&torrent_create).await;
            stop_torrents(torrents.as_ref()).await;
            handle.shutdown().await.ok();
            // A route the shutdown takes down is not down.
            if let Some(task) = &route_events {
                task.abort();
            }
            bounded_shutdown_step("proxies", proxies.stop_all()).await;
            // The pipeline's end is its drain, and the drain ends in database
            // writes, so it is waited for and never left behind. Each wait
            // inside it bounds or names itself.
            if let Err(join_error) = pipeline_task.await {
                error!(error = %join_error, "pipeline task failed during HTTP shutdown");
            }
            finalize_event_persistence(event_persistence_task, &event_persistence_shutdown).await;
            rss_task.abort();
            bounded_shutdown_step("watch folder", watch_folder.stop()).await;
            metrics_history_task.abort();
            usage_history_task.abort();
            heartbeat_task.abort();
            maintenance_task.abort();
            update_check_task.abort();
            starter_lists_task.abort();
            i2p_browsing_task.abort();
            vpn_accounts_task.abort();
            semantic_promotion_task.abort();
            server_transfer_maintenance.abort();
            quota_events.abort();
            waited_shutdown_write(
                "server download usage flush",
                wiring::flush_server_transfer_usage(
                    Arc::clone(&server_transfer_policy),
                    "serve HTTP exit",
                ),
            )
            .await;
            usage::record_and_flush(&usage_recorder, &usage_sources, &db).await;
            return match result {
                Ok(Ok(())) => Err("HTTP server exited unexpectedly".into()),
                Ok(Err(error)) => Err(error),
                Err(join_error) => Err(format!("HTTP server task failed: {join_error}").into()),
            };
        }
    };

    match stop {
        ServeStop::Signal => info!("received shutdown signal, shutting down"),
        ServeStop::Restart => info!("restart requested, shutting down before starting again"),
        ServeStop::ExitOnly => {
            info!("application upgrade handed off to its installer, shutting down")
        }
        ServeStop::BundleRelaunch => {
            info!("application bundle upgraded, asking the desktop wrapper to relaunch")
        }
    }
    update_check_task.abort();
    starter_lists_task.abort();
    i2p_browsing_task.abort();
    vpn_accounts_task.abort();
    auto_backup_scheduler.abort();
    bounded_shutdown_step("automatic backup scheduler", auto_backup_scheduler).await;
    tokio::join!(
        waited_shutdown_write("backup in progress", backup.shutdown()),
        waited_shutdown_write("schedule actions", schedule_task.shutdown()),
    );
    // Before the network stops; see the HTTP shutdown arm above.
    stop_rules(&rules).await;
    stop_reruns(&post_processing_executor).await;
    stop_posting(&posting).await;
    stop_torrent_create(&torrent_create).await;
    stop_torrents(torrents.as_ref()).await;
    handle.shutdown().await.ok();
    // A route the shutdown takes down is not down.
    if let Some(task) = &route_events {
        task.abort();
    }
    bounded_shutdown_step("proxies", proxies.stop_all()).await;
    // Waited for, not bounded: see the HTTP shutdown arm above.
    if let Err(join_error) = pipeline_task.await {
        error!(error = %join_error, "pipeline task failed during shutdown");
    }
    finalize_event_persistence(event_persistence_task, &event_persistence_shutdown).await;
    server_task.abort();
    // Awaited, not just aborted: a restart rebinds this port immediately, and
    // on Windows a listening socket that outlives this process by a moment is
    // enough to fail that bind. So a restart waits for the listener however
    // long it takes; any other stop ends this process for good, which
    // closes the socket, and leaves a server that does not end behind.
    if matches!(stop, ServeStop::Restart) {
        let _ = waited_shutdown_step("HTTP server", server_task).await;
    } else {
        bounded_shutdown_step("HTTP server", server_task).await;
    }
    rss_task.abort();
    bounded_shutdown_step("watch folder", watch_folder.stop()).await;
    metrics_history_task.abort();
    usage_history_task.abort();
    heartbeat_task.abort();
    maintenance_task.abort();
    semantic_promotion_task.abort();
    server_transfer_maintenance.abort();
    quota_events.abort();
    waited_shutdown_write(
        "server download usage flush",
        wiring::flush_server_transfer_usage(
            Arc::clone(&server_transfer_policy),
            stop.flush_context(),
        ),
    )
    .await;
    usage::record_and_flush(&usage_recorder, &usage_sources, &db).await;
    // The last thing an orderly run says about itself: how much memory it ever
    // held. A run that ended on purpose and one that was killed for its size
    // are only distinguishable if the orderly one leaves this behind.
    heartbeat::log_peak_rss();

    Ok(stop)
}

// The torrent client's tick and jobs stop and its sessions close, before
// the routes they ride go away.
async fn stop_torrents(torrents: Option<&weaver_server_core::torrents::service::TorrentService>) {
    if let Some(torrents) = torrents {
        torrents.stop().await;
    }
}

// A torrent job's hash stops; the job is queued again at the next start.
async fn stop_torrent_create(service: &weaver_server_core::torrent_create::TorrentCreateService) {
    bounded_shutdown_step("torrent creation", service.shutdown()).await;
}

// The scripts rules started stop, then the pass, before what it acts on does.
async fn stop_rules(rules: &weaver_server_rules_jobs::RulesServer) {
    bounded_shutdown_step("rules", rules.stop()).await;
}

// The scripts run again for finished jobs stop, each recorded as cancelled.
async fn stop_reruns(
    executor: &weaver_server_core::post_processing::executor::PostProcessingExecutor,
) {
    bounded_shutdown_step("post-processing reruns", executor.stop()).await;
}

// The posting run stops after the article in flight, its state and staging
// kept for the next start, before the routes it posts on go away.
async fn stop_posting(posting: &weaver_server_core::posting::PostingService) {
    bounded_shutdown_step("posting", posting.shutdown()).await;
}

// Start-up says once how many jobs it queued for restoration; each job's own
// line is DEBUG. A job that could not be queued is an error of its own.
async fn enqueue_restore_tickets(
    handle: &SchedulerHandle,
    candidates: Vec<weaver_server_core::operations::RestoreCandidate>,
) {
    let total = candidates.len();
    let mut failed = 0usize;
    for candidate in candidates {
        match handle.restore_job(candidate.request).await {
            Ok(()) => debug!(job_id = candidate.job_id.0, "job queued for restoration"),
            Err(e) => {
                failed += 1;
                error!(job_id = candidate.job_id.0, error = %e, "failed to queue job restoration")
            }
        }
    }
    if total > 0 {
        info!(
            queued = total - failed,
            failed, "jobs queued for restoration"
        );
    }
}

#[cfg(test)]
mod restore_ticket_tests {
    use super::*;
    use weaver_server_core::{JobId, JobSpec, JobStatus, RestoreJobRequest, SharedPipelineState};

    #[tokio::test]
    async fn recovered_rows_are_visible_and_controllable_before_pipeline_start() {
        let state = SharedPipelineState::new(weaver_server_core::PipelineMetrics::new(), vec![]);
        let (events, _) = broadcast::channel(16);
        let handle = SchedulerHandle::new(events, state);
        let candidates =
            [JobId(42), JobId(7)].map(|job_id| weaver_server_core::operations::RestoreCandidate {
                job_id,
                queue_position: None,
                request: RestoreJobRequest {
                    job_id,
                    job_hash: [0; 32],
                    spec: JobSpec {
                        name: format!("restore-{}", job_id.0),
                        password: None,
                        category: None,
                        metadata: Default::default(),
                        files: vec![],
                        total_bytes: 0,
                    },
                    detected_archives: Default::default(),
                    file_identities: Default::default(),
                    status: JobStatus::Queued,
                    download_state: None,
                    post_state: None,
                    run_state: None,
                    queued_repair_at_epoch_ms: None,
                    queued_extract_at_epoch_ms: None,
                    paused_resume_status: None,
                    paused_resume_download_state: None,
                    paused_resume_post_state: None,
                    working_dir: Location::local(PathBuf::from(format!(
                        "restore-fixture/{}",
                        job_id.0
                    ))),
                    restart: None,
                },
            });

        enqueue_restore_tickets(&handle, candidates.into()).await;

        let first_view = handle.list_jobs();
        assert_eq!(
            first_view.iter().map(|job| job.job_id).collect::<Vec<_>>(),
            vec![JobId(42), JobId(7)]
        );
        assert!(first_view.iter().all(|job| {
            job.download_wait_reason
                == Some(weaver_server_core::jobs::wait_reason::WaitCode::Restoring.into())
        }));
        handle.pause_job(JobId(42)).await.unwrap();
        handle.cancel_job(JobId(7)).await.unwrap();
        // Still listed: a cancelled job leaves the queue only once its
        // history row commits, and no actor runs here to commit it.
        assert_eq!(handle.list_jobs().len(), 2);
        assert!(handle.queued_job_ids().contains(&JobId(7)));
    }
}

// The GraphQL endpoint as a script on this host reaches it, given the address
// the server bound and the path it is served under.
fn script_api_url(bound: SocketAddr, base_url: &str) -> String {
    let host = match bound.ip() {
        std::net::IpAddr::V4(ip) if ip.is_unspecified() => std::net::Ipv4Addr::LOCALHOST.into(),
        std::net::IpAddr::V6(ip) if ip.is_unspecified() => std::net::Ipv6Addr::LOCALHOST.into(),
        ip => ip,
    };
    format!(
        "http://{}{base_url}/graphql",
        SocketAddr::new(host, bound.port())
    )
}

#[cfg(test)]
mod script_api_url_tests {
    use super::script_api_url;

    #[test]
    fn scripts_are_sent_to_an_address_they_can_connect_to() {
        for (bound, base_url, expected) in [
            ("127.0.0.1:6789", "", "http://127.0.0.1:6789/graphql"),
            ("0.0.0.0:6789", "", "http://127.0.0.1:6789/graphql"),
            (
                "192.0.2.7:8080",
                "/weaver",
                "http://192.0.2.7:8080/weaver/graphql",
            ),
            ("[::]:6789", "", "http://[::1]:6789/graphql"),
            (
                "[2001:db8::7]:6789",
                "/dl",
                "http://[2001:db8::7]:6789/dl/graphql",
            ),
        ] {
            assert_eq!(
                script_api_url(bound.parse().unwrap(), base_url),
                expected,
                "{bound}"
            );
        }
    }
}

// An explicit legacy migration may establish its first login with the startup
// code. Never infer that permission from missing credentials alone: a completed
// or unrecognized authenticated policy must continue to require recovery.
fn prepare_credentialless_legacy_migration(
    db: &Database,
    explicit_migration: bool,
) -> Result<(), weaver_server_core::StateError> {
    use weaver_server_core::security::{PolicyRevision, SETTING_SECURITY_POLICY_REVISION};

    if explicit_migration
        && matches!(
            db.get_setting(SETTING_SECURITY_POLICY_REVISION)?
                .as_deref()
                .map(PolicyRevision::from_stored),
            None | Some(Some(PolicyRevision::Legacy))
        )
        && db.initial_setup_completion()?
            == weaver_server_core::auth::repository::SetupCompletion::NotCompleted
        && db.get_auth_credentials()?.is_none()
    {
        // This persists the authenticated revision and pending claim together,
        // so a restart resumes setup even after the migration override is removed.
        db.mark_initial_setup_pending()?;
    }
    Ok(())
}

#[cfg(test)]
mod migration_tests {
    use super::prepare_credentialless_legacy_migration;
    use weaver_server_core::Database;
    use weaver_server_core::auth::repository::AuthRepositoryQueries;
    use weaver_server_core::auth::repository::{
        SETUP_COMPLETED_SETTING_KEY, SETUP_PENDING_SETTING_KEY,
    };
    use weaver_server_core::security::{
        AUTHENTICATED_POLICY_REVISION, SETTING_SECURITY_POLICY_REVISION,
    };
    use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
    use weaver_server_core::settings::queries::SettingsQueries;

    #[test]
    fn credentialless_legacy_migration_resumes_after_restart_without_override() {
        for revision in [None, Some("legacy-v1")] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("migration.db");
            {
                let db = Database::open(&path).unwrap();
                if let Some(revision) = revision {
                    db.set_setting(SETTING_SECURITY_POLICY_REVISION, revision)
                        .unwrap();
                }
                prepare_credentialless_legacy_migration(&db, true).unwrap();
                assert!(db.get_setting(SETUP_PENDING_SETTING_KEY).unwrap().is_some());
                assert!(db.get_auth_credentials().unwrap().is_none());
            }
            let db = Database::open(&path).unwrap();
            prepare_credentialless_legacy_migration(&db, false).unwrap();
            assert!(db.get_setting(SETUP_PENDING_SETTING_KEY).unwrap().is_some());
            assert_eq!(
                db.get_setting(SETTING_SECURITY_POLICY_REVISION)
                    .unwrap()
                    .as_deref(),
                Some(AUTHENTICATED_POLICY_REVISION),
            );
        }
    }

    #[test]
    fn missing_credentials_do_not_reopen_established_or_unknown_policy() {
        for revision in [
            None,
            Some("legacy-v1"),
            Some(AUTHENTICATED_POLICY_REVISION),
            Some("unknown"),
        ] {
            for completed in [false, true] {
                for explicit in [false, true] {
                    let db = Database::open_in_memory().unwrap();
                    if let Some(revision) = revision {
                        db.set_setting(SETTING_SECURITY_POLICY_REVISION, revision)
                            .unwrap();
                    }
                    if completed {
                        db.set_setting(SETUP_COMPLETED_SETTING_KEY, "1700000000")
                            .unwrap();
                    }
                    prepare_credentialless_legacy_migration(&db, explicit).unwrap();
                    assert_eq!(
                        db.get_setting(SETUP_PENDING_SETTING_KEY).unwrap().is_some(),
                        explicit && !completed && matches!(revision, None | Some("legacy-v1")),
                        "revision={revision:?}, completed={completed}, explicit={explicit}",
                    );
                }
            }
        }
    }

    #[test]
    fn migration_retains_existing_credentials_without_opening_setup() {
        let db = Database::open_in_memory().unwrap();
        db.set_auth_credentials("admin", "existing-hash").unwrap();
        prepare_credentialless_legacy_migration(&db, true).unwrap();
        assert!(db.get_setting(SETUP_PENDING_SETTING_KEY).unwrap().is_none());
        assert_eq!(
            db.get_auth_credentials().unwrap().unwrap().password_hash,
            "existing-hash"
        );
    }
}

// Why the serve loop is leaving a healthy process: a signal, or a restart the
// operator asked for. The teardown is identical; only the last step differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServeStop {
    Signal,
    Restart,
    // Shut down and stay down: an upgrade handed the installation to a helper
    // that needs these files released.
    ExitOnly,
    // Shut down with the code that asks the desktop wrapper to relaunch the
    // application from the bundle an upgrade just replaced.
    BundleRelaunch,
}

impl From<weaver_server_core::runtime::restart::RestartAction> for ServeStop {
    fn from(action: weaver_server_core::runtime::restart::RestartAction) -> Self {
        use weaver_server_core::runtime::restart::RestartAction;
        match action {
            RestartAction::Restart => Self::Restart,
            RestartAction::ExitOnly => Self::ExitOnly,
            RestartAction::BundleRelaunch => Self::BundleRelaunch,
        }
    }
}

impl ServeStop {
    // The owner of the log guard supplies the drain before any exec/exit path
    // that skips Rust destructors. Teardown has completed before this point.
    pub(crate) fn finish(
        self,
        desktop_secret: Option<&ProofSecret>,
        drain_logs: impl FnOnce(),
    ) -> Result<(), Box<dyn std::error::Error>> {
        match self {
            Self::Restart => restart::restart_now(desktop_secret, drain_logs).map_err(Into::into),
            Self::Signal | Self::ExitOnly => {
                drain_logs();
                Ok(())
            }
            Self::BundleRelaunch => {
                drain_logs();
                std::process::exit(crate::bundle_relaunch::BUNDLE_RELAUNCH_EXIT_CODE)
            }
        }
    }

    fn flush_context(self) -> &'static str {
        match self {
            Self::Signal => "serve shutdown",
            Self::Restart => "serve restart",
            Self::ExitOnly => "serve upgrade handoff",
            Self::BundleRelaunch => "serve bundle relaunch",
        }
    }
}

// Signal the event-persistence task to stop and await its final
// `flush_write_queue`. That is a database write, so it is waited for to its
// end; a slow one is warned about once.
// Called after the pipeline task has completed (its broadcast sender dropped),
// so the only remaining reason the task is still running is the long-lived
// senders held by `SchedulerHandle` and its service clones.
async fn finalize_event_persistence(
    task: tokio::task::JoinHandle<()>,
    shutdown: &Arc<tokio::sync::Notify>,
) {
    // `notify_one` (not `notify_waiters`) stores a permit if the task is mid-batch
    // rather than parked on `notified()`, so the shutdown signal cannot be lost.
    shutdown.notify_one();
    if let Err(join_error) = waited_shutdown_write("event persistence flush", task).await {
        error!(error = %join_error, "event persistence task failed during shutdown");
    }
}
