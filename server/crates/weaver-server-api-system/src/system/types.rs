// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{ComplexObject, Context, SimpleObject};
use serde::{Deserialize, Serialize};
use weaver_server_api_types::jobs::types::{GlobalQueueState, QueueSummary};

use weaver_server_api_types::system::types::{
    JobDownloadRate, Metrics, ProviderConnections, ProviderHoldoff, ServerActivity,
    ServerHealthState, ServerTier, TorrentPresence, TorrentRates, UploadPresence,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct SystemMetricsSnapshot {
    pub metrics: Metrics,
    pub global_state: GlobalQueueState,
    /// Servers currently refusing new connections as over their limit.
    pub provider_holdoffs: Vec<ProviderHoldoff>,
    /// Download rate of every job currently transferring, sampled on the same
    /// tick and pushed on the same cadence as `metrics.currentDownloadSpeed`.
    /// A queue row that reads its rate from here cannot drift from the global
    /// gauge the way the event-driven queue item, published at most once a
    /// second, always did.
    pub job_download_rates: Vec<JobDownloadRate>,
    /// Connections each server has open right now, on the same cadence, so a
    /// connection meter can follow the pool instead of waiting for the next
    /// `serverHealth` read.
    pub provider_connections: Vec<ProviderConnections>,
    /// Whether torrents are on and whether there are torrents, so the web
    /// shows torrent controls while either holds.
    pub torrents: TorrentPresence,
    /// What every torrent downloads and uploads right now, beside
    /// `metrics.currentDownloadSpeed`, which counts Usenet alone.
    pub torrent_rates: TorrentRates,
    /// Whether posting is on and whether there are upload jobs.
    pub uploads: UploadPresence,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct SystemStatus {
    pub version: String,
    pub global_state: GlobalQueueState,
    pub summary: QueueSummary,
}

/// Live health for one configured news server, derived from the NNTP connection pool.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct ServerHealth {
    pub host: String,
    pub port: u16,
    /// `host:port` label.
    pub label: String,
    /// "PRIMARY" for every fill server on the top priority level, "BACKUP"
    /// for every other server (lower levels and backfill servers).
    pub tier: ServerTier,
    /// One of "healthy", "degraded", "cooling_down", "disabled".
    pub state: ServerHealthState,
    /// What this server is doing right now, as one word a rail can lead with:
    /// "downloading", "idle", "preparing", "over_limit", "cooling_down",
    /// "degraded" or "disabled". A bare connection fraction reads as a fault
    /// when the pool is deliberately holding back, so the state is the
    /// headline and the counts are the detail.
    pub activity: ServerActivity,
    /// When the current activity is expected to end, if the daemon knows:
    /// the holdoff deadline while "over_limit", the cooldown deadline while
    /// "cooling_down". Absent for every activity that has no deadline.
    pub activity_until_epoch_ms: Option<u64>,
    /// Sockets currently open to this server — owned lanes, warm lanes and
    /// async pool connections alike — whether or not they carry a request.
    pub connections_open: u32,
    /// Open sockets currently carrying a request.
    pub connections_busy: u32,
    /// Currently in-use connections (max - available permits).
    pub connections_active: u32,
    /// Configured maximum connections (legacy field).
    pub connections_max: u32,
    /// Saved operator-configured maximum connections.
    pub connections_configured: u32,
    /// End of the current provider over-limit holdoff, if one is active.
    pub capacity_penalty_until_epoch_ms: Option<u64>,
    /// Active NNTP runtime generation.
    pub runtime_generation: u64,
    /// EWMA request latency in milliseconds. Reads 50.0, the figure server
    /// ranking starts from, until a first request has been timed; use
    /// `measuredLatencyMs` to tell a measurement from that start value.
    pub latency_ms: f64,
    /// EWMA request latency in milliseconds, absent until a first request
    /// to this server has been timed.
    pub measured_latency_ms: Option<f64>,
    /// EWMA command-to-status-line wait for BODY fetches, in milliseconds.
    /// Absent until the download lanes have taken an unbiased sample.
    pub body_latency_ms: Option<f64>,
    /// EWMA status-line-to-terminator wait for one article, in milliseconds:
    /// what the article itself costs on the wire.
    pub body_transfer_ms: Option<f64>,
    /// "good", "moderate" or "slow" for `bodyLatencyMs`.
    pub body_latency_band: Option<String>,
    /// BODY pipelining depth the lanes currently run at; 1 is sequential,
    /// and a server pinned sequential always reads 1.
    pub body_pipeline_depth: u32,
    /// Set while the server is held sequential after twice failing to answer
    /// a pipelined batch cleanly. The hold ends in a trial at depth 2: a
    /// clean trial clears this, an unclean one holds the server again for
    /// twice as long, up to two hours. A reorder or a priority change keeps
    /// the hold; a change of host, port or username, or a restart, starts
    /// the server afresh.
    pub body_pipelining_pinned_sequential: bool,
    /// Requests the connection answered, whatever the answer: a server
    /// that says "no such article" is a working connection and counts here.
    /// What it had is in `articlesFound` and `articlesNotFound`.
    pub success_count: u64,
    /// Requests the connection failed: refused, timed out, dropped or
    /// answered out of protocol. A "no such article" answer is not one.
    pub failure_count: u64,
    pub consecutive_failures: u32,
    /// Connections that died before reaching a healthy age, recently.
    pub premature_deaths: u32,
    /// Out of use: switched off by a fault, or in a transport cooldown still
    /// running. A capacity hold is not down. The data-used ledger counts time
    /// down by the same rule.
    pub down: bool,
    /// The server's saved id, which the data-used ledger counts it under.
    pub server_id: Option<u32>,
    /// This server's position in the connection pool, which is its
    /// `ServerId`. Two configured servers may share a host and port, so the
    /// pool position, not the address, says which server this is.
    #[graphql(skip)]
    #[serde(skip)]
    pub pool_index: usize,
    /// The server's configured id, which its counters are kept under.
    #[graphql(skip)]
    #[serde(skip)]
    pub stable_server_id: Option<u32>,
}

impl ServerHealth {
    // What this server answered to article requests, read only when a query
    // asks for one of the two figures, and found by the server's id.
    fn article_outcomes(
        &self,
        ctx: &Context<'_>,
    ) -> Option<weaver_server_core::ServerArticleOutcomes> {
        ctx.data_opt::<weaver_server_core::SchedulerHandle>()?
            .server_article_outcomes(self.stable_server_id?)
    }
}

#[ComplexObject]
impl ServerHealth {
    /// When this server was first seen in its current state, in epoch
    /// milliseconds. Absent until the data-used ledger has read it once.
    async fn state_since_epoch_ms(&self, ctx: &Context<'_>) -> Option<u64> {
        let recorder = ctx
            .data_opt::<Option<std::sync::Arc<weaver_server_core::operations::UsageRecorder>>>()?
            .as_ref()?;
        let (state, since) = recorder.server_state_since(self.server_id?)?;
        if ServerHealthState::from(state) != self.state {
            return None;
        }
        u64::try_from(since)
            .ok()
            .map(|sec| sec.saturating_mul(1000))
    }
    /// Article requests this server answered with the article, counted
    /// since Weaver last started. The count starts again at every start.
    async fn articles_found(&self, ctx: &Context<'_>) -> u64 {
        self.article_outcomes(ctx)
            .map_or(0, |outcomes| outcomes.found)
    }
    /// Article requests this server answered "no such article", counted
    /// since Weaver last started; the article may still have come from
    /// another server. The count starts again at every start.
    async fn articles_not_found(&self, ctx: &Context<'_>) -> u64 {
        self.article_outcomes(ctx)
            .map_or(0, |outcomes| outcomes.not_found)
    }
    async fn legs(
        &self,
        ctx: &Context<'_>,
    ) -> Vec<weaver_server_api_types::networking::NetworkLegFlow> {
        let Some(handle) = ctx.data_opt::<weaver_server_core::SchedulerHandle>() else {
            return Vec::new();
        };
        let Some(pool) = handle.nntp_pool() else {
            return Vec::new();
        };
        let Some(config) = pool.server_configs().get(self.pool_index) else {
            return Vec::new();
        };
        if config.host != self.host || config.port != self.port {
            return Vec::new();
        }
        let consumer = format!("server:{}", config.dialer.server);
        handle.proxy_runtime().map_or_default(|runtime| {
            weaver_server_api_types::resolve::network::flow(&runtime)
                .legs
                .into_iter()
                .filter(|leg| leg.consumer == consumer)
                .collect()
        })
    }
    /// The resolved address new connections to this server dial, once an
    /// address race has picked one. Absent before the first connect and for
    /// a server reached through a proxy.
    async fn pinned_address(&self, ctx: &Context<'_>) -> Option<String> {
        if let Some(leg) =
            self.legs(ctx).await.into_iter().find(|leg| {
                leg.path.kind == weaver_server_api_types::networking::LegPathKind::Direct
            })
        {
            return leg.pinned_address;
        }
        let live_pool = ctx
            .data_opt::<weaver_server_core::SchedulerHandle>()
            .and_then(|handle| handle.nntp_pool());
        let pool = live_pool.or_else(|| {
            ctx.data_opt::<Option<std::sync::Arc<weaver_nntp::pool::NntpPool>>>()
                .and_then(Clone::clone)
        })?;
        pinned_address_in(&pool, self.pool_index, &self.host, self.port)
    }
}

// The pinned address of the server at `pool_index`. A pool rebuilt since the
// health row was read may hold a different server there; that reads as no
// pin rather than another server's.
pub(crate) fn pinned_address_in(
    pool: &weaver_nntp::pool::NntpPool,
    pool_index: usize,
    host: &str,
    port: u16,
) -> Option<String> {
    let config = pool.server_configs().get(pool_index)?;
    if config.host != host || config.port != port {
        return None;
    }
    pool.address_plan_snapshot(weaver_nntp::ServerId(pool_index))?
        .pinned
        .map(|address| address.ip().to_string())
}
