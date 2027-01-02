// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;

use crate::system::metrics_history::{build_metrics_history, tier_for_range};
use crate::system::types::{ServerHealth, SystemStatus};
use graphql_turbo::{Context, Object, Result};
use std::sync::Arc;
use weaver_nntp::pool::NntpPool;
use weaver_server_api_core::auth::{AdminGuard, ReadGuard, graphql_error};
use weaver_server_api_core::observability::with_timed_config_read;
use weaver_server_api_types::jobs::types::metrics_from_snapshot;
use weaver_server_api_types::resolve::queue::global_queue_state;
use weaver_server_api_types::system::types::{
    ApplicationUpgradeStatus, ConfiguredStorage, DecoderTierGql, DeploymentEnvironmentGql,
    DiskCapacity, KernelComponentGql, KernelSelectionInfo, MetricsHistoryRangeGql, ScriptOfferGql,
    ServerRestartCapability, StorageCapacityCaveat, SystemComputeInfo, SystemInfo,
    SystemMemoryInfo, SystemStorageProfile,
};
use weaver_server_api_types::system::types::{
    DirectoryBrowseResult, DiskUsage, DownloadBlock, Metrics, MetricsHistoryResult,
    ServiceLogsPayload, UpdateStatus,
};
use weaver_server_api_types::system::types::{ServerActivity, ServerHealthState, ServerTier};
use weaver_server_core::categories::CompletionParentError;
use weaver_server_core::operations::metrics_store::OperationsMetricsStoreQueries;
use weaver_server_core::operations::{OnDemandSpace, Reach, StorageCapacity};
use weaver_server_core::runtime::log_buffer::LogRingBuffer;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::{Database, SchedulerHandle};
use weaver_server_disk::store::Location;

// What the system's facts are probed for.
weaver_server_api_core::selected_field::selected_fields! {
    SystemInfoField of "SystemInfo" {
        ConfiguredStorage => "configuredStorage",
    }
}

// What a torrent history's days are read for.
weaver_server_api_core::selected_field::selected_fields! {
    TorrentHistorySpanField of "TorrentHistory" {
        Today => "today",
        RangeStart => "rangeStart",
        RangeEnd => "rangeEnd",
        Total => "total",
    }
}

// What a torrent history is read for beside its days.
weaver_server_api_core::selected_field::selected_fields! {
    TorrentHistoryField of "TorrentHistory" {
        Trackers => "trackers",
        Live => "live",
    }
}

// What a server's health is worked out for.
weaver_server_api_core::selected_field::selected_fields! {
    ServerHealthField of "ServerHealth" {
        Activity => "activity",
    }
}

#[derive(Default)]
pub struct SystemQuery;

#[Object]
impl SystemQuery {
    /// The running weaver binary version.
    async fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    /// Whether this server offers scripts. Fixed for as long as it runs.
    #[graphql(guard = "ReadGuard")]
    async fn script_offer(&self, ctx: &Context<'_>) -> Result<ScriptOfferGql> {
        Ok(
            weaver_server_core::post_processing::offer::script_offer(ctx.data::<Database>()?)
                .into(),
        )
    }
    /// Latest stable Weaver release information observed by the background checker.
    #[graphql(guard = "ReadGuard")]
    async fn update_status(&self, ctx: &Context<'_>) -> Result<UpdateStatus> {
        let service = ctx.data::<weaver_server_core::update_check::UpdateCheckService>()?;
        Ok(service.status().into())
    }
    /// In-application upgrade availability and this installation's eligibility.
    #[graphql(guard = "ReadGuard")]
    async fn application_upgrade_status(
        &self,
        ctx: &Context<'_>,
    ) -> Result<ApplicationUpgradeStatus> {
        let service =
            ctx.data::<weaver_server_core::application_upgrade::ApplicationUpgradeService>()?;
        Ok(service.snapshot().into())
    }
    /// Safe runtime and storage facts for the built-in troubleshooting UI.
    #[graphql(guard = "ReadGuard")]
    async fn system_info(&self, ctx: &Context<'_>) -> Result<SystemInfo> {
        let runtime = ctx.data::<weaver_server_api_core::context::SystemRuntimeContext>()?;
        let config = ctx.data::<SharedConfig>()?;
        let database = ctx.data::<Database>()?;
        // The folders are read and looked at only when the query asks for
        // them: a look can wait on a slow disk.
        let configured_storage = if SystemInfoField::ConfiguredStorage.asked(&ctx.look_ahead()) {
            let storage_inputs =
                with_timed_config_read(config, "system.query.system_info", |cfg| {
                    configured_storage_inputs(cfg)
                })
                .await;
            // Each folder is answered by the disk owner: a current reading,
            // or a look of its own, all looked at together.
            let storage = ctx
                .data::<weaver_server_core::SharedPipelineState>()?
                .storage_capacity();
            configured_storage(storage.as_deref(), storage_inputs).await
        } else {
            Vec::new()
        };

        let environment = weaver_server_core::runtime::environment::detect_runtime_environment();
        let profile = runtime
            .profile
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let simd = &profile.cpu.simd;
        let mut simd_features = Vec::new();
        if simd.sse42 {
            simd_features.push("SSE 4.2".to_string());
        }
        if simd.avx2 {
            simd_features.push("AVX2".to_string());
        }
        if simd.avx512 {
            simd_features.push("AVX-512".to_string());
        }
        if simd.neon {
            simd_features.push("NEON".to_string());
        }

        let effective_limit_bytes = profile
            .memory
            .cgroup_limit
            .map(|limit| profile.memory.total_bytes.min(limit))
            .unwrap_or(profile.memory.total_bytes);

        Ok(SystemInfo {
            version: env!("CARGO_PKG_VERSION").to_string(),
            uptime_seconds: runtime.started_at.elapsed().as_secs_f64(),
            deployment: deployment_environment_gql(environment.deployment),
            operating_system: environment.operating_system.into(),
            architecture: environment.architecture.to_string(),
            database_engine: database.engine().into(),
            compute: SystemComputeInfo {
                physical_cores: u32::try_from(profile.cpu.physical_cores).unwrap_or(u32::MAX),
                logical_cores: u32::try_from(profile.cpu.logical_cores).unwrap_or(u32::MAX),
                cgroup_limit: profile.cpu.cgroup_limit,
                decoder_tier: decoder_tier_gql(weaver_yenc::simd::selected_decoder_tier()),
                simd_features,
                kernels: weaver_server_core::runtime::kernels::selected_kernels()
                    .into_iter()
                    .map(kernel_selection_info)
                    .collect(),
            },
            memory: SystemMemoryInfo {
                total_bytes: profile.memory.total_bytes,
                available_at_startup_bytes: profile.memory.available_bytes,
                cgroup_limit_bytes: profile.memory.cgroup_limit,
                effective_limit_bytes,
            },
            primary_storage: SystemStorageProfile {
                storage_class: profile.disk.storage_class.into(),
                filesystem: profile.disk.filesystem.label().to_owned(),
                startup_random_read_iops: profile.disk.random_read_iops,
            },
            configured_storage,
        })
    }
    /// Whether Weaver can restart itself here, and the deployment that decided
    /// it — everything the security wizard needs in one field.
    ///
    /// Deliberately its own small field rather than part of `systemInfo`,
    /// whose resolver probes storage: the wizard asks this on every app load,
    /// so the answer has to stay cheap.
    #[graphql(guard = "AdminGuard")]
    async fn server_restart(&self) -> ServerRestartCapability {
        use weaver_server_core::runtime::restart::{
            resolvable_executable, restart_capability, ui_restart_enabled,
        };

        // One detection answers both the restart rule and the deployment the
        // wizard's bind question branches on.
        let environment = weaver_server_core::runtime::environment::detect_runtime_environment();
        let capability = restart_capability(
            &environment,
            resolvable_executable().as_deref(),
            ui_restart_enabled(),
        );
        restart_capability_gql(&capability, environment.deployment)
    }
    /// System status facade for integrations.
    #[graphql(guard = "ReadGuard")]
    async fn system_status(&self, ctx: &Context<'_>) -> Result<SystemStatus> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let config = ctx.data::<SharedConfig>()?;
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        let metrics = handle.get_metrics();
        let max_download_speed = with_timed_config_read(
            config,
            "system.query.system_status.max_download_speed",
            |cfg| cfg.bandwidth.download_bps,
        )
        .await;
        let global_state = global_queue_state(
            &handle.state().holds(),
            &handle.get_download_block(),
            max_download_speed,
        );
        Ok(SystemStatus {
            version: env!("CARGO_PKG_VERSION").to_string(),
            global_state,
            summary: weaver_server_api_shared::queue::summary(state, &metrics),
        })
    }
    /// Whether torrents are on and whether there are torrents: the same
    /// reading `systemMetricsUpdates` carries as `torrents`.
    #[graphql(guard = "ReadGuard")]
    async fn torrent_presence(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::system::types::TorrentPresence> {
        let enabled = ctx.data::<SharedConfig>()?.read().await.torrent.enabled;
        Ok(weaver_server_api_types::system::types::TorrentPresence::of(
            *ctx.data::<weaver_server_core::torrents::TorrentAvailability>()?,
            enabled,
            ctx.data_opt::<weaver_server_core::torrents::service::TorrentService>(),
        ))
    }
    /// Whether posting is on and whether there are upload jobs: the same
    /// reading `systemMetricsUpdates` carries as `uploads`.
    #[graphql(guard = "ReadGuard")]
    async fn upload_presence(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::system::types::UploadPresence> {
        let enabled = ctx.data::<SharedConfig>()?.read().await.posting.enabled;
        Ok(weaver_server_api_types::system::types::UploadPresence::of(
            enabled,
            ctx.data_opt::<weaver_server_core::posting::UploadActivity>(),
        ))
    }
    /// What every torrent downloads and uploads right now: the same reading
    /// `systemMetricsUpdates` carries as `torrentRates`.
    #[graphql(guard = "ReadGuard")]
    async fn torrent_rates(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::system::types::TorrentRates> {
        Ok(weaver_server_api_types::system::types::TorrentRates::of(
            ctx.data_opt::<weaver_server_core::torrents::service::TorrentService>(),
        ))
    }
    /// System metrics facade for integrations.
    #[graphql(guard = "ReadGuard")]
    async fn system_metrics(&self, ctx: &Context<'_>) -> Result<Metrics> {
        let handle = ctx.data::<SchedulerHandle>()?;
        Ok(metrics_from_snapshot(&handle.get_metrics()))
    }
    /// Tiered local metrics history for the built-in monitoring UI.
    #[graphql(guard = "ReadGuard")]
    async fn metrics_history(
        &self,
        ctx: &Context<'_>,
        range: MetricsHistoryRangeGql,
    ) -> Result<MetricsHistoryResult> {
        let db = ctx.data::<Database>()?.clone();
        let now_epoch_sec = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let since_epoch_sec = now_epoch_sec - range.window_sec();
        let tier = tier_for_range(range);

        tokio::task::spawn_blocking(move || {
            db.read_metrics_history(tier, since_epoch_sec, now_epoch_sec)
                .map(build_metrics_history)
        })
        .await
        .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?
        .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))
    }
    /// Data used per day by each server or category: today, this week (from
    /// Monday), this month, this year, all time and the asked range, each
    /// date in the range, and the jobs finished today and in the range. All
    /// dates are this host's local dates.
    #[graphql(guard = "ReadGuard")]
    async fn usage_history(
        &self,
        ctx: &Context<'_>,
        range: crate::system::usage_history::UsageRange,
        kind: Option<crate::system::usage_history::UsageConsumerKindGql>,
    ) -> Result<crate::system::usage_history::UsageHistory> {
        use crate::system::usage_history::{load_usage_history, local_today, usage_period};
        let period = usage_period(&range)
            .map_err(|error| graphql_error(RefusalCode::InvalidInput, error.to_string()))?;
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || load_usage_history(&db, local_today(), period, kind.map(Into::into)),
            state_error,
        )
        .await
    }
    /// NZB jobs finished and repaired per day, each stage's runs and time,
    /// and, from the history of the jobs that finished in the range, the
    /// recovery they posted and fetched and why the failed ones failed.
    #[graphql(guard = "ReadGuard")]
    async fn integrity_history(
        &self,
        ctx: &Context<'_>,
        range: crate::system::usage_history::UsageRange,
    ) -> Result<crate::system::usage_history::IntegrityHistory> {
        use crate::system::usage_history::{load_integrity_history, local_today, usage_period};
        let period = usage_period(&range)
            .map_err(|error| graphql_error(RefusalCode::InvalidInput, error.to_string()))?;
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || load_integrity_history(&db, local_today(), period),
            state_error,
        )
        .await
    }
    /// Torrent data per day, all together and by tracker: from peers, to
    /// peers and seeding time; and the peers connected now.
    #[graphql(guard = "ReadGuard")]
    async fn torrent_history(
        &self,
        ctx: &Context<'_>,
        range: crate::system::usage_history::UsageRange,
    ) -> Result<crate::system::usage_history::TorrentHistory> {
        use crate::system::usage_history::{
            TorrentHistoryWants, TorrentLiveTotals, load_torrent_history, local_today, usage_period,
        };
        let period = usage_period(&range)
            .map_err(|error| graphql_error(RefusalCode::InvalidInput, error.to_string()))?;
        let fields = ctx.look_ahead();
        let wants = TorrentHistoryWants {
            span: TorrentHistorySpanField::any_asked(&fields),
            trackers: TorrentHistoryField::Trackers.asked(&fields),
        };
        let live = match TorrentHistoryField::Live.asked(&fields) {
            true => ctx
                .data_opt::<weaver_server_core::torrents::service::TorrentService>()
                .map_or_default(|torrents| TorrentLiveTotals::of(&torrents.metrics().published)),
            false => TorrentLiveTotals::default(),
        };
        if !wants.span && !wants.trackers {
            return Ok(crate::system::usage_history::TorrentHistory::live_only(
                live,
            ));
        }
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(
            move || load_torrent_history(&db, local_today(), period, wants, live),
            state_error,
        )
        .await
    }
    #[graphql(guard = "AdminGuard")]
    async fn browse_directories(
        &self,
        ctx: &Context<'_>,
        path: Option<String>,
        include_files: Option<bool>,
    ) -> Result<DirectoryBrowseResult> {
        let config = ctx.data::<SharedConfig>()?;
        let default_path = with_timed_config_read(
            config,
            "system.query.browse_directories.default_path",
            |cfg| cfg.complete_dir(),
        )
        .await;
        let explicit_path = path
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let requested_path = if let Some(path) = explicit_path {
            Location::from_text(&path)
        } else {
            absolutize_default_browse_path(default_path)
                .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?
        };

        let at = requested_path.clone();
        let listing = weaver_server_api_core::observability::request_read(ctx, at, move || {
            weaver_server_core::operations::browse_directories(
                &requested_path,
                include_files.unwrap_or(false),
            )
        })
        .await?
        .map_err(|error| {
            use weaver_server_core::operations::BrowseDirectoryError;
            let code = match &error {
                BrowseDirectoryError::NotAbsolute
                | BrowseDirectoryError::NotADirectory
                | BrowseDirectoryError::Missing
                | BrowseDirectoryError::NotReadable => RefusalCode::InvalidInput,
                BrowseDirectoryError::Folder(_) | BrowseDirectoryError::Unlisted(_) => {
                    RefusalCode::Internal
                }
            };
            graphql_error(code, error.to_string())
        })?;

        Ok(listing.into())
    }
    /// How full the disk under a folder is, for a folder that is not saved yet.
    ///
    /// A folder that does not exist yet reports the disk it would be created
    /// on. The answer is best effort: a network mount that does not answer
    /// within a few seconds reports an error instead of holding the request.
    // The disk owner answers: its cached reading when current, else one
    // look of its own at the folder or the nearest folder above it.
    #[graphql(guard = "AdminGuard")]
    async fn path_storage(&self, ctx: &Context<'_>, path: String) -> ConfiguredStorage {
        let requested = Location::from_text(path.trim());
        let label = requested.to_string();
        let storage = ctx
            .data_opt::<weaver_server_core::SharedPipelineState>()
            .and_then(|state| state.storage_capacity());
        let drive = drive(storage.as_deref(), &requested);
        let caveat = capacity_caveat(storage.as_deref(), &requested);
        let space = StorageCapacity::path_space(storage.as_deref(), requested).await;
        storage_row(Vec::new(), label, space, drive, caveat)
    }
    /// Return recent log records from the in-memory ring buffer.
    #[graphql(guard = "AdminGuard")]
    async fn service_logs(
        &self,
        ctx: &Context<'_>,
        #[graphql(default = 250)] limit: i32,
    ) -> Result<ServiceLogsPayload> {
        let buffer = ctx.data::<LogRingBuffer>()?;
        let records = weaver_server_core::operations::snapshot_service_logs(buffer, limit);
        let count = records.len() as i32;
        Ok(ServiceLogsPayload { records, count })
    }
    /// The live log filter directives.
    #[graphql(guard = "AdminGuard")]
    async fn log_filter(&self) -> Result<weaver_server_api_types::system::types::LogFilter> {
        weaver_server_core::runtime::log_filter::current_directives()
            .map(Into::into)
            .ok_or_else(|| {
                graphql_error(
                    RefusalCode::Internal,
                    weaver_server_core::runtime::log_filter::LogFilterError::NotInstalled
                        .to_string(),
                )
            })
    }
    /// Get current pipeline metrics.
    async fn metrics(&self, ctx: &Context<'_>) -> Result<Metrics> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let snapshot = handle.get_metrics();
        Ok(Metrics::from(&snapshot))
    }
    /// Check whether the pipeline is globally paused.
    async fn is_paused(&self, ctx: &Context<'_>) -> Result<bool> {
        let handle = ctx.data::<SchedulerHandle>()?;
        Ok(handle.is_globally_paused())
    }
    /// Current global download block state (manual pause or download quota).
    async fn download_block(&self, ctx: &Context<'_>) -> Result<DownloadBlock> {
        let handle = ctx.data::<SchedulerHandle>()?;
        Ok(DownloadBlock::from(&handle.get_download_block()))
    }

    /// Live per-server NNTP health (connections, latency, state) for the monitoring dashboard.
    #[graphql(guard = "ReadGuard")]
    async fn server_health(&self, ctx: &Context<'_>) -> Result<Vec<ServerHealth>> {
        let handle = ctx.data::<weaver_server_core::SchedulerHandle>()?;
        let live_pool = handle.nntp_pool();
        let runtime_generation = handle
            .nntp_runtime_activation()
            .map(|activation| activation.generation)
            .unwrap_or(0);
        let fallback_pool = ctx
            .data_opt::<Option<Arc<NntpPool>>>()
            .and_then(Clone::clone);
        let transport = handle.download_transport_health();
        // Open sockets only mean "preparing" while a job is waiting to fetch
        // through them; the pool's keep-alive after a finished download, or a
        // paused queue, holds the same sockets open with nothing to prepare.
        // Only `activity` reads it, and only to tell "preparing" from "idle",
        // so a query that does not select `activity` does not look.
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        let work_waiting = ServerHealthField::Activity.asked(&ctx.look_ahead())
            && !handle.is_globally_paused()
            && state.read_queue(|inner| inner.work_waiting());
        match live_pool.or(fallback_pool) {
            Some(pool) => {
                Ok(
                    collect_server_health(&pool, runtime_generation, &transport, work_waiting)
                        .await,
                )
            }
            None => Ok(Vec::new()),
        }
    }

    /// Filesystem capacity for the configured storage directories (data / intermediate / complete).
    #[graphql(guard = "ReadGuard")]
    async fn disk_usage(&self, ctx: &Context<'_>) -> Result<Vec<DiskUsage>> {
        let config = ctx.data::<SharedConfig>()?;
        let dirs = with_timed_config_read(config, "system.query.disk_usage", |cfg| {
            vec![
                ("Data".to_string(), cfg.data_dir.clone()),
                ("Intermediate downloads".to_string(), cfg.intermediate_dir()),
                ("Complete library".to_string(), cfg.complete_dir()),
            ]
        })
        .await;
        let storage = ctx
            .data::<weaver_server_core::SharedPipelineState>()?
            .storage_capacity();
        Ok(disk_usage_rows(storage.as_deref(), dirs).await)
    }
}

#[derive(Debug)]
struct ConfiguredStorageInput {
    labels: Vec<String>,
    path: Location,
    error: Option<CompletionParentError>,
}

fn configured_storage_inputs(
    config: &weaver_server_core::settings::Config,
) -> Vec<ConfiguredStorageInput> {
    let complete_dir = Location::from_text(&config.complete_dir());
    let mut inputs = Vec::new();
    push_storage_input(&mut inputs, "Data", Location::local(&config.data_dir));
    push_storage_input(
        &mut inputs,
        "Intermediate downloads",
        Location::from_text(&config.intermediate_dir()),
    );
    push_storage_input(&mut inputs, "Complete library", complete_dir.clone());

    let mut categories = config.categories.iter().collect::<Vec<_>>();
    categories.sort_by_key(|category| category.name.to_ascii_lowercase());
    for category in categories {
        let label = format!("Category: {}", category.name);
        match weaver_server_core::categories::completion_parent(
            &complete_dir,
            &config.categories,
            Some(&category.name),
        ) {
            Ok(path) => push_storage_input(&mut inputs, label, path),
            Err(error) => inputs.push(ConfiguredStorageInput {
                labels: vec![label],
                path: category
                    .dest_dir
                    .as_deref()
                    .map(Location::from_text)
                    .unwrap_or_else(|| complete_dir.join(&category.name)),
                error: Some(error),
            }),
        }
    }
    inputs
}

fn push_storage_input(
    inputs: &mut Vec<ConfiguredStorageInput>,
    label: impl Into<String>,
    path: Location,
) {
    let label = label.into();
    if let Some(existing) = inputs
        .iter_mut()
        .find(|input| input.error.is_none() && input.path == path)
    {
        existing.labels.push(label);
    } else {
        inputs.push(ConfiguredStorageInput {
            labels: vec![label],
            path,
            error: None,
        });
    }
}

// One row per configured folder, each answered by the disk owner at the
// folder itself: a folder not made yet reports why, as a look at it does.
// The folders are looked at together, so the request waits one look's
// limit at most.
async fn configured_storage(
    storage: Option<&StorageCapacity>,
    inputs: Vec<ConfiguredStorageInput>,
) -> Vec<ConfiguredStorage> {
    let asks: Vec<(Location, Reach)> = inputs
        .iter()
        .filter(|input| input.error.is_none())
        .map(|input| (input.path.clone(), Reach::Exact))
        .collect();
    let mut spaces = StorageCapacity::spaces(storage, &asks).await.into_iter();
    inputs
        .into_iter()
        .map(|input| {
            let path = input.path.to_string();
            match input.error {
                Some(error) => ConfiguredStorage {
                    labels: input.labels,
                    path,
                    capacity: None,
                    error: Some(error.to_string()),
                    drive: None,
                    capacity_caveat: None,
                },
                None => storage_row(
                    input.labels,
                    path,
                    spaces.next().expect("one answer per ask"),
                    drive(storage, &input.path),
                    capacity_caveat(storage, &input.path),
                ),
            }
        })
        .collect()
}

// The drive the disk owner holds `path` on, from its memory alone: a path
// it has not read yet is queued to be read off this thread and answers
// null until then.
fn drive(storage: Option<&StorageCapacity>, path: &Location) -> Option<String> {
    let volume = storage?.volume(path);
    volume.disk.is_some().then(|| volume.label.clone())
}

// Why the figures read at `path` may be another disk's, from the disk
// owner's memory alone, as `drive` is.
fn capacity_caveat(
    storage: Option<&StorageCapacity>,
    path: &Location,
) -> Option<StorageCapacityCaveat> {
    use weaver_server_core::operations::disk::HostShare;

    storage?.volume(path).host_share().map(|share| match share {
        HostShare::DockerDesktop => StorageCapacityCaveat::DockerDesktopFileShare,
    })
}

// A row from the disk owner's answer.
fn storage_row(
    labels: Vec<String>,
    path: String,
    space: OnDemandSpace,
    drive: Option<String>,
    capacity_caveat: Option<StorageCapacityCaveat>,
) -> ConfiguredStorage {
    let (capacity, error) = match space {
        OnDemandSpace::Read(space) => (Some(disk_capacity(space)), None),
        OnDemandSpace::Failed(error) => (None, Some(unavailable(&error))),
        OnDemandSpace::Lost(error) => (None, Some(error.to_string())),
        OnDemandSpace::TimedOut => (None, Some(DID_NOT_ANSWER.to_string())),
    };
    ConfiguredStorage {
        labels,
        path,
        capacity,
        error,
        drive,
        capacity_caveat,
    }
}

const DID_NOT_ANSWER: &str = "Filesystem capacity did not answer in time.";

fn disk_capacity(space: weaver_server_core::operations::DiskSpace) -> DiskCapacity {
    DiskCapacity {
        total_bytes: space.total_bytes,
        used_bytes: space.used_bytes(),
        free_bytes: space.available_bytes,
    }
}

fn unavailable(error: &impl std::fmt::Display) -> String {
    format!("Filesystem capacity is unavailable for this path: {error}")
}

// `diskUsage` rows, each answered by the disk owner at the folder itself,
// looked at together. A folder that cannot be read is left out, as a
// failed look always left it out.
async fn disk_usage_rows(
    storage: Option<&StorageCapacity>,
    dirs: Vec<(String, String)>,
) -> Vec<DiskUsage> {
    let asks: Vec<(Location, Reach)> = dirs
        .iter()
        .map(|(_, path)| (Location::from_text(path), Reach::Exact))
        .collect();
    let spaces = StorageCapacity::spaces(storage, &asks).await;
    dirs.into_iter()
        .zip(spaces)
        .filter_map(|((label, path), space)| {
            let OnDemandSpace::Read(space) = space else {
                tracing::debug!(%label, %path, "disk usage row omitted: no reading");
                return None;
            };
            Some(DiskUsage {
                label,
                total_bytes: space.total_bytes,
                used_bytes: space.used_bytes(),
                free_bytes: space.available_bytes,
                path,
            })
        })
        .collect()
}

fn restart_capability_gql(
    capability: &weaver_server_core::runtime::restart::RestartCapability,
    deployment: weaver_server_core::runtime::environment::DeploymentEnvironment,
) -> ServerRestartCapability {
    ServerRestartCapability {
        supported: capability.supported,
        refusal: capability.refused.map(Into::into),
        reason: capability.refused.map(|refused| refused.to_string()),
        deployment: deployment_environment_gql(deployment),
    }
}

fn deployment_environment_gql(
    value: weaver_server_core::runtime::environment::DeploymentEnvironment,
) -> DeploymentEnvironmentGql {
    use weaver_server_core::runtime::environment::DeploymentEnvironment;
    match value {
        DeploymentEnvironment::Native => DeploymentEnvironmentGql::Native,
        DeploymentEnvironment::Docker => DeploymentEnvironmentGql::Docker,
        DeploymentEnvironment::Container => DeploymentEnvironmentGql::Container,
    }
}

fn kernel_selection_info(
    value: weaver_server_core::runtime::kernels::KernelSelection,
) -> KernelSelectionInfo {
    use weaver_server_core::runtime::kernels::KernelComponent;
    KernelSelectionInfo {
        component: match value.component {
            KernelComponent::YencDecode => KernelComponentGql::YencDecode,
            KernelComponent::YencCrc32 => KernelComponentGql::YencCrc32,
            KernelComponent::Par2Repair => KernelComponentGql::Par2Repair,
            KernelComponent::Par2Md5 => KernelComponentGql::Par2Md5,
            KernelComponent::Par2Crc32 => KernelComponentGql::Par2Crc32,
            KernelComponent::RarRecovery => KernelComponentGql::RarRecovery,
            KernelComponent::RarCrc32 => KernelComponentGql::RarCrc32,
            KernelComponent::RarSha1 => KernelComponentGql::RarSha1,
            KernelComponent::RarAes => KernelComponentGql::RarAes,
        },
        library: value.library.to_string(),
        ladder: value.ladder.into_iter().map(str::to_string).collect(),
        kernel: value.kernel.to_string(),
        pinned_by: value.pinned_by.map(str::to_string),
    }
}

fn decoder_tier_gql(value: weaver_yenc::simd::SelectedDecoderTier) -> DecoderTierGql {
    use weaver_yenc::simd::SelectedDecoderTier;
    match value {
        SelectedDecoderTier::Avx512Vbmi2 => DecoderTierGql::Avx512Vbmi2,
        SelectedDecoderTier::Avx2 => DecoderTierGql::Avx2,
        SelectedDecoderTier::Avx => DecoderTierGql::Avx,
        SelectedDecoderTier::Sse41 => DecoderTierGql::Sse41,
        SelectedDecoderTier::Ssse3 => DecoderTierGql::Ssse3,
        SelectedDecoderTier::Sse2 => DecoderTierGql::Sse2,
        SelectedDecoderTier::Neon => DecoderTierGql::Neon,
        SelectedDecoderTier::Scalar => DecoderTierGql::Scalar,
    }
}

// Rebase a monotonic deadline on the wall clock, so a browser can count down
// to it. A deadline already in the past has nothing left to show.
fn instant_to_epoch_ms(until: std::time::Instant) -> Option<u64> {
    let remaining = until.saturating_duration_since(std::time::Instant::now());
    if remaining.is_zero() {
        return None;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis();
    u64::try_from(now.saturating_add(remaining.as_millis())).ok()
}

// How many sockets one server has connected, and how many of those are
// carrying a request.
//
// The socket budget owns physical sockets, so it is the only place that can
// separate "a socket exists" from "a socket is carrying a request": a lane
// parked on an open connection is neither a free permit nor a fetch in
// flight. A socket still dialing is not open yet; everything else that is
// not idling or closing is busy. `serverHealth` and the live metrics stream
// both read through here so the two never disagree.
pub(crate) fn server_socket_counts(pool: &NntpPool, idx: usize) -> (u32, u32) {
    let sockets = pool.socket_budget_snapshot(idx);
    let open = sockets.physical.saturating_sub(sockets.dialing);
    let busy = open
        .saturating_sub(sockets.owned_idle)
        .saturating_sub(sockets.closing);
    (open as u32, busy as u32)
}

// Snapshot per-server health from the live NNTP pool. Mirrors the per-server fields
// emitted by the Prometheus exporter (`collect_server_health` in the app binary), shaped
// for the GraphQL monitoring API. Every fill server on the top priority level is a
// primary, however many there are; every other server is a backup.
async fn collect_server_health(
    pool: &NntpPool,
    runtime_generation: u64,
    transport: &[weaver_server_core::ServerTransportHealth],
    work_waiting: bool,
) -> Vec<ServerHealth> {
    struct ServerLoadSnapshot {
        host: String,
        port: u16,
        tier: ServerTier,
        active: usize,
        configured: usize,
        penalty_until: Option<u64>,
        open: u32,
        busy: u32,
        server_id: Option<u32>,
    }

    let configs = pool.server_configs();
    let tiers = server_tiers(pool.server_groups(), pool.server_backfill_flags());
    // Read connection load outside the health lock.
    let pre: Vec<ServerLoadSnapshot> = configs
        .iter()
        .enumerate()
        .map(|(idx, cfg)| {
            let (_, max_connections) = pool.server_load(idx);
            let active = pool.active_connections(idx);
            let configured = pool
                .configured_connections(weaver_nntp::ServerId(idx))
                .unwrap_or(max_connections);
            let penalty_until = pool.over_limit_until_epoch_ms(weaver_nntp::ServerId(idx));
            let (open, busy) = server_socket_counts(pool, idx);
            let tier = tiers[idx];
            ServerLoadSnapshot {
                host: cfg.host.clone(),
                port: cfg.port,
                tier,
                active,
                configured,
                penalty_until,
                open,
                busy,
                server_id: pool
                    .stable_server_id(weaver_nntp::ServerId(idx))
                    .map(|id| id.0),
            }
        })
        .collect();

    // Whether any server in the pool is carrying a request right now. Open
    // sockets on a server that is not are only "preparing" when nothing else
    // is fetching either; behind a busy primary they are simply waiting.
    let pool_busy = pre.iter().any(|snapshot| snapshot.busy > 0);
    // Each server's transport entry, the first listed as before, found once
    // rather than searched for per server.
    let mut transport_by_server = std::collections::HashMap::with_capacity(transport.len());
    for entry in transport {
        transport_by_server.entry(entry.server_idx).or_insert(entry);
    }

    let health = pool.health().lock().await;
    let now = std::time::Instant::now();
    pre.into_iter()
        .enumerate()
        .map(|(idx, snapshot)| {
            let srv = health.server(idx);
            let body = transport_by_server.get(&idx).copied();
            let state = match srv.state() {
                weaver_nntp::ServerState::Healthy => ServerHealthState::Healthy,
                weaver_nntp::ServerState::Degraded { .. } => ServerHealthState::Degraded,
                weaver_nntp::ServerState::CoolingDown { .. } => ServerHealthState::CoolingDown,
                weaver_nntp::ServerState::Disabled { .. } => ServerHealthState::Disabled,
            };
            let open = snapshot.open;
            let busy = snapshot.busy;
            let activity = weaver_server_api_types::system::types::server_activity(
                state,
                snapshot.penalty_until.is_some(),
                work_waiting,
                pool_busy,
                open,
                busy,
            );
            // The holdoff already carries a wall-clock deadline; a cooldown or
            // a quarantine carries a monotonic one, which only means anything
            // to the browser once it is rebased on the wall clock here.
            let activity_until = match activity {
                ServerActivity::OverLimit => snapshot.penalty_until,
                ServerActivity::CoolingDown => match srv.state() {
                    weaver_nntp::ServerState::CoolingDown { until, .. } => {
                        instant_to_epoch_ms(*until)
                    }
                    _ => None,
                },
                ServerActivity::Disabled => match srv.state() {
                    weaver_nntp::ServerState::Disabled { until, .. } => instant_to_epoch_ms(*until),
                    _ => None,
                },
                ServerActivity::Downloading
                | ServerActivity::Idle
                | ServerActivity::Preparing
                | ServerActivity::Degraded => None,
            };
            ServerHealth {
                label: format!("{}:{}", snapshot.host, snapshot.port),
                host: snapshot.host,
                port: snapshot.port,
                tier: snapshot.tier,
                state,
                activity,
                activity_until_epoch_ms: activity_until,
                connections_open: open,
                connections_busy: busy,
                connections_active: snapshot.active as u32,
                connections_max: snapshot.configured as u32,
                connections_configured: snapshot.configured as u32,
                capacity_penalty_until_epoch_ms: snapshot.penalty_until,
                runtime_generation,
                latency_ms: health.latency_ms(idx),
                measured_latency_ms: health.measured_latency_ms(idx),
                body_latency_ms: body.and_then(|entry| entry.latency_ms),
                body_transfer_ms: body.and_then(|entry| entry.transfer_ms),
                body_latency_band: body.and_then(|entry| entry.latency_band.map(Into::into)),
                // A server the lanes have not touched yet reads as sequential
                // rather than as a hole in the card.
                body_pipeline_depth: body.map_or(1, |entry| entry.pipeline_depth),
                body_pipelining_pinned_sequential: body
                    .is_some_and(|entry| entry.pinned_sequential),
                success_count: srv.success_count,
                failure_count: srv.failure_count,
                consecutive_failures: srv.consecutive_failures,
                premature_deaths: health.recent_premature_deaths(idx) as u32,
                down: srv.state().is_down(now),
                server_id: snapshot.server_id,
                pool_index: idx,
                stable_server_id: pool
                    .stable_server_id(weaver_nntp::ServerId(idx))
                    .map(|stable_id| stable_id.0),
            }
        })
        .collect()
}

// "PRIMARY" for every fill server on the top priority level (the lowest
// priority number any fill server has), "BACKUP" for every other server:
// lower levels and backfill servers. One pass for the level, one for the
// labels, whatever the number of servers and levels.
fn server_tiers(groups: &[u32], backfill: &[bool]) -> Vec<ServerTier> {
    let top = groups
        .iter()
        .zip(backfill)
        .filter(|(_, backfill)| !**backfill)
        .map(|(group, _)| *group)
        .min();
    groups
        .iter()
        .zip(backfill)
        .map(|(group, backfill)| {
            if !backfill && Some(*group) == top {
                ServerTier::Primary
            } else {
                ServerTier::Backup
            }
        })
        .collect()
}

fn absolutize_default_browse_path(path: String) -> std::io::Result<Location> {
    let at = Location::from_text(&path);
    match at.local_path() {
        Some(path) if !path.is_absolute() => {
            std::env::current_dir().map(|cwd| Location::local(cwd.join(path)))
        }
        Some(_) | None => Ok(at),
    }
}

#[cfg(test)]
mod server_tier_tests {
    use crate::system::query::server_tiers;
    use weaver_server_api_types::system::types::ServerTier;

    // Thirteen servers over five levels, three of them on the top level and
    // one a backfill server placed on it: all three fill servers are
    // primaries, and nothing else is.
    #[test]
    fn every_fill_server_on_the_top_level_is_a_primary() {
        let groups = [0, 0, 0, 0, 1, 1, 2, 2, 2, 3, 3, 4, 4];
        let mut backfill = [false; 13];
        backfill[3] = true;
        backfill[12] = true;
        let tiers = server_tiers(&groups, &backfill);
        assert_eq!(tiers[..3], [ServerTier::Primary; 3]);
        assert!(
            tiers[3..].iter().all(|tier| *tier == ServerTier::Backup),
            "{tiers:?}"
        );
    }

    // The top level is the lowest priority number in use, not zero, and a
    // pool of backfill servers alone has no primary.
    #[test]
    fn the_top_level_is_the_lowest_number_a_fill_server_has() {
        assert_eq!(
            server_tiers(&[0, 5, 5, 9], &[true, false, false, false]),
            [
                ServerTier::Backup,
                ServerTier::Primary,
                ServerTier::Primary,
                ServerTier::Backup
            ]
        );
        assert_eq!(
            server_tiers(&[0, 1], &[true, true]),
            [ServerTier::Backup, ServerTier::Backup]
        );
        assert!(server_tiers(&[], &[]).is_empty());
    }
}

#[cfg(test)]
mod restart_tests {
    use super::restart_capability_gql;
    use graphql_turbo::resolver_utils::enum_value;
    use weaver_server_core::runtime::environment::DeploymentEnvironment;
    use weaver_server_core::runtime::restart::{RestartCapability, RestartRefused};

    #[test]
    fn each_refused_restart_is_named_beside_its_sentence() {
        for refused in RestartRefused::ALL {
            let answer = restart_capability_gql(
                &RestartCapability::unsupported(refused),
                DeploymentEnvironment::Native,
            );
            assert!(!answer.supported);
            assert_eq!(
                enum_value(answer.refusal.unwrap()).to_string(),
                refused.as_str()
            );
            let sentence = match refused {
                RestartRefused::DisabledByOperator => {
                    "restarting from the UI is disabled by WEAVER_UI_RESTART in this \
                     deployment's environment. Restart Weaver the way you normally start it."
                }
                RestartRefused::DockerContainer => {
                    "Weaver is running in a Docker container, where the container runtime \
                     decides restarts. Restart the container instead."
                }
                RestartRefused::Container => {
                    "Weaver is running in a container, where the container runtime decides \
                     restarts. Restart the container instead."
                }
                RestartRefused::NoExecutable => {
                    "Weaver cannot find its own program file, so it cannot start itself \
                     again. Restart it the way you normally start it."
                }
                RestartRefused::UnknownSystem => {
                    "Weaver does not know how to restart itself on this operating system. \
                     Restart it the way you normally start it."
                }
            };
            assert_eq!(answer.reason.as_deref(), Some(sentence));
        }
        let able = restart_capability_gql(
            &RestartCapability::supported(),
            DeploymentEnvironment::Native,
        );
        assert!(able.supported);
        assert_eq!((able.refusal, able.reason), (None, None));
    }
}
