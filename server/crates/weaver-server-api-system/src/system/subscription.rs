// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::system::types::SystemMetricsSnapshot;
use graphql_turbo::{Context, Result, Subscription};
use tokio_stream::{Stream, StreamExt};
use weaver_server_api_core::auth::{AdminGuard, ReadGuard};
use weaver_server_api_types::resolve::queue::global_queue_state;
use weaver_server_api_types::system::types::{
    JobDownloadRate, ProviderConnections, ProviderHoldoff, TorrentPresence, UploadPresence,
};
use weaver_server_api_types::system::types::{Metrics, UpdateStatus};
use weaver_server_core::SchedulerHandle;
use weaver_server_core::posting::UploadActivity;
use weaver_server_core::runtime::log_buffer::LogRingBuffer;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::torrents::service::TorrentService;

#[derive(Default)]
pub struct SystemSubscription;

const METRICS_UPDATE_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

#[Subscription]
impl SystemSubscription {
    /// Subscribe to live log lines from the service, as text.
    #[graphql(guard = "AdminGuard")]
    async fn service_log_lines(&self, ctx: &Context<'_>) -> Result<impl Stream<Item = String>> {
        let buffer = ctx.data::<LogRingBuffer>()?;
        let rx = buffer.subscribe();
        Ok(
            tokio_stream::wrappers::BroadcastStream::new(rx).filter_map(|result| {
                result
                    .ok()
                    .map(|record| weaver_server_core::runtime::log_buffer::text_line(&record))
            }),
        )
    }

    /// Subscribe to live log records from the service, one JSON object each.
    #[graphql(guard = "AdminGuard")]
    async fn service_log_records(&self, ctx: &Context<'_>) -> Result<impl Stream<Item = String>> {
        let buffer = ctx.data::<LogRingBuffer>()?;
        let rx = buffer.subscribe();
        Ok(tokio_stream::wrappers::BroadcastStream::new(rx).filter_map(|result| result.ok()))
    }

    /// Subscribe to release-check state changes, including the initial snapshot.
    #[graphql(guard = "ReadGuard")]
    async fn update_status_updates(
        &self,
        ctx: &Context<'_>,
    ) -> Result<impl Stream<Item = UpdateStatus>> {
        let mut receiver = ctx
            .data::<weaver_server_core::update_check::UpdateCheckService>()?
            .subscribe();
        Ok(async_stream::stream! {
            let initial = receiver.borrow().clone();
            yield initial.into();
            while receiver.changed().await.is_ok() {
                let status = receiver.borrow().clone();
                yield status.into();
            }
        })
    }

    /// Subscribe to upgrade progress, including the current snapshot.
    #[graphql(guard = "ReadGuard")]
    async fn application_upgrade_updates(
        &self,
        ctx: &Context<'_>,
    ) -> Result<impl Stream<Item = weaver_server_api_types::system::types::ApplicationUpgradeStatus>>
    {
        let service = ctx
            .data::<weaver_server_core::application_upgrade::ApplicationUpgradeService>()?
            .clone();
        let mut runs = service.subscribe();
        // The snapshot carries the release check as well as the run, so a
        // release found after the page subscribed has to reach it too, or the
        // install action stays hidden until the page is remounted.
        let mut releases = ctx
            .data::<weaver_server_core::update_check::UpdateCheckService>()?
            .subscribe();
        Ok(async_stream::stream! {
            yield service.snapshot().into();
            loop {
                let changed = tokio::select! {
                    changed = runs.changed() => changed,
                    changed = releases.changed() => changed,
                };
                if changed.is_err() {
                    break;
                }
                yield service.snapshot().into();
            }
        })
    }

    /// Subscribe to cadence-driven system metrics and global queue state.
    #[graphql(guard = "ReadGuard")]
    async fn system_metrics_updates(
        &self,
        ctx: &Context<'_>,
    ) -> Result<impl Stream<Item = SystemMetricsSnapshot>> {
        let handle = ctx.data::<SchedulerHandle>()?.clone();
        let config = ctx.data::<SharedConfig>()?.clone();
        let torrents = ctx.data_opt::<TorrentService>().cloned();
        let uploads = ctx.data_opt::<UploadActivity>().cloned();
        let availability = *ctx.data::<weaver_server_core::torrents::TorrentAvailability>()?;
        let initial_metrics = handle.get_metrics();

        Ok(async_stream::stream! {
            let sources = Sources {
                torrents: torrents.as_ref(),
                availability,
                uploads: uploads.as_ref(),
            };
            let mut last =
                build_system_metrics_snapshot(&handle, &config, sources, initial_metrics).await;
            yield last.clone();

            let mut interval = tokio::time::interval(METRICS_UPDATE_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                interval.tick().await;
                let metrics = handle.get_metrics();
                let snapshot =
                    build_system_metrics_snapshot(&handle, &config, sources, metrics).await;
                // An idle server's gauges sit still; a tick that would send
                // the client exactly what it already has sends nothing.
                if snapshot == last {
                    continue;
                }
                last = snapshot.clone();
                yield snapshot;
            }
        })
    }
}

// What the snapshot reads beside the scheduler and the settings.
#[derive(Clone, Copy)]
struct Sources<'a> {
    torrents: Option<&'a TorrentService>,
    availability: weaver_server_core::torrents::TorrentAvailability,
    uploads: Option<&'a UploadActivity>,
}

async fn build_system_metrics_snapshot(
    handle: &SchedulerHandle,
    config: &SharedConfig,
    sources: Sources<'_>,
    metrics: weaver_server_core::MetricsSnapshot,
) -> SystemMetricsSnapshot {
    let Sources {
        torrents,
        availability,
        uploads,
    } = sources;
    let metrics = Metrics::from(&metrics);
    let download_block = handle.get_download_block();
    let (speed_limit_bytes_per_sec, torrents_enabled, posting_enabled) = {
        let config = config.read().await;
        (
            config.bandwidth.download_bps,
            config.torrent.enabled,
            config.posting.enabled,
        )
    };
    let pool = handle.nntp_pool();
    let provider_holdoffs = pool.as_deref().map_or_default(provider_holdoffs);
    let provider_connections = pool.as_deref().map_or_default(provider_connections);
    // Same read the queue readers make, minus the clone: the job list and the
    // metrics snapshot are both written by the orchestrator's 100 ms tick, so
    // the two figures here are at most one tick apart.
    let job_download_rates = handle
        .job_download_rates()
        .into_iter()
        .map(|(job_id, rate_bps)| JobDownloadRate {
            job_id: job_id.0,
            rate_bps,
        })
        .collect();

    SystemMetricsSnapshot {
        metrics,
        global_state: global_queue_state(
            &handle.state().holds(),
            &download_block,
            speed_limit_bytes_per_sec,
        ),
        provider_holdoffs,
        job_download_rates,
        provider_connections,
        torrents: TorrentPresence::of(availability, torrents_enabled, torrents),
        torrent_rates: weaver_server_api_types::system::types::TorrentRates::of(torrents),
        uploads: UploadPresence::of(posting_enabled, uploads),
    }
}

// A few atomic loads per server, the same counts `serverHealth` reports.
fn provider_connections(pool: &weaver_nntp::pool::NntpPool) -> Vec<ProviderConnections> {
    pool.server_configs()
        .iter()
        .enumerate()
        .map(|(idx, cfg)| {
            let max = pool
                .configured_connections(weaver_nntp::ServerId(idx))
                .unwrap_or_else(|| pool.server_load(idx).1);
            let (open, busy) = crate::system::query::server_socket_counts(pool, idx);
            ProviderConnections {
                label: format!("{}:{}", cfg.host, cfg.port),
                active: pool.active_connections(idx) as u32,
                max: max as u32,
                open,
                busy,
            }
        })
        .collect()
}

// One atomic load per server; empty in the steady state.
fn provider_holdoffs(pool: &weaver_nntp::pool::NntpPool) -> Vec<ProviderHoldoff> {
    pool.server_configs()
        .iter()
        .enumerate()
        .filter_map(|(idx, cfg)| {
            let until_epoch_ms = pool.over_limit_until_epoch_ms(weaver_nntp::ServerId(idx))?;
            Some(ProviderHoldoff {
                label: format!("{}:{}", cfg.host, cfg.port),
                until_epoch_ms,
            })
        })
        .collect()
}
