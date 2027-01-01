// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::proxies::{RoutingPolicyGql, RoutingStatus};
use crate::resolve::routes::{
    policy_for, posting_policy_for, posting_route_for, posting_status_for, status_for,
};
use crate::resolve::servers::certificate_fingerprint;
use base64::Engine;
use chrono::Local;
use graphql_turbo::{ComplexObject, Context, Enum, InputObject, Result, SimpleObject};
use weaver_server_api_core::observability::spawn_blocking_db;
use weaver_server_core::Database;
use weaver_server_core::bandwidth::QuotaWeekday;
use weaver_server_core::proxies::{Consumer, ProxiesPersistenceQueries};
use weaver_server_core::servers::{
    DownloadLimitsFault, ServerDownloadQuotaConfig, ServerDownloadQuotaPeriod,
    latency_band::LatencyBand, transfer_policy::ServerDownloadQuotaSnapshot,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
pub enum ServerDownloadQuotaPeriodGql {
    #[default]
    OneTime,
    Daily,
    Weekly,
    Monthly,
}

impl From<ServerDownloadQuotaPeriod> for ServerDownloadQuotaPeriodGql {
    fn from(value: ServerDownloadQuotaPeriod) -> Self {
        match value {
            ServerDownloadQuotaPeriod::OneTime => Self::OneTime,
            ServerDownloadQuotaPeriod::Daily => Self::Daily,
            ServerDownloadQuotaPeriod::Weekly => Self::Weekly,
            ServerDownloadQuotaPeriod::Monthly => Self::Monthly,
        }
    }
}

impl From<ServerDownloadQuotaPeriodGql> for ServerDownloadQuotaPeriod {
    fn from(value: ServerDownloadQuotaPeriodGql) -> Self {
        match value {
            ServerDownloadQuotaPeriodGql::OneTime => Self::OneTime,
            ServerDownloadQuotaPeriodGql::Daily => Self::Daily,
            ServerDownloadQuotaPeriodGql::Weekly => Self::Weekly,
            ServerDownloadQuotaPeriodGql::Monthly => Self::Monthly,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
pub enum ServerDownloadQuotaWeekdayGql {
    #[default]
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

impl From<QuotaWeekday> for ServerDownloadQuotaWeekdayGql {
    fn from(value: QuotaWeekday) -> Self {
        match value {
            QuotaWeekday::Mon => Self::Mon,
            QuotaWeekday::Tue => Self::Tue,
            QuotaWeekday::Wed => Self::Wed,
            QuotaWeekday::Thu => Self::Thu,
            QuotaWeekday::Fri => Self::Fri,
            QuotaWeekday::Sat => Self::Sat,
            QuotaWeekday::Sun => Self::Sun,
        }
    }
}

impl From<ServerDownloadQuotaWeekdayGql> for QuotaWeekday {
    fn from(value: ServerDownloadQuotaWeekdayGql) -> Self {
        match value {
            ServerDownloadQuotaWeekdayGql::Mon => Self::Mon,
            ServerDownloadQuotaWeekdayGql::Tue => Self::Tue,
            ServerDownloadQuotaWeekdayGql::Wed => Self::Wed,
            ServerDownloadQuotaWeekdayGql::Thu => Self::Thu,
            ServerDownloadQuotaWeekdayGql::Fri => Self::Fri,
            ServerDownloadQuotaWeekdayGql::Sat => Self::Sat,
            ServerDownloadQuotaWeekdayGql::Sun => Self::Sun,
        }
    }
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct ServerDownloadQuota {
    pub enabled: bool,
    pub limit_bytes: u64,
    pub period: ServerDownloadQuotaPeriodGql,
    pub reset_time_minutes_local: u16,
    pub weekly_reset_weekday: ServerDownloadQuotaWeekdayGql,
    pub monthly_reset_day: u8,
    pub lifetime_bytes: u64,
    pub used_bytes: u64,
    pub reserved_bytes: u64,
    pub remaining_bytes: u64,
    pub blocked: bool,
    pub window_starts_at_epoch_ms: Option<f64>,
    pub window_ends_at_epoch_ms: Option<f64>,
    pub timezone_name: String,
}

impl ServerDownloadQuota {
    pub fn from_config(
        config: &ServerDownloadQuotaConfig,
        snapshot: Option<&ServerDownloadQuotaSnapshot>,
    ) -> Self {
        let fallback_timezone =
            std::env::var("TZ").unwrap_or_else(|_| Local::now().offset().to_string());
        Self {
            enabled: config.enabled,
            limit_bytes: config.limit_bytes,
            period: config.period.into(),
            reset_time_minutes_local: config.reset_time_minutes_local,
            weekly_reset_weekday: config.weekly_reset_weekday.into(),
            monthly_reset_day: config.monthly_reset_day,
            lifetime_bytes: snapshot.map_or(0, |value| value.lifetime_bytes),
            used_bytes: snapshot.map_or(0, |value| value.used_bytes),
            reserved_bytes: snapshot.map_or(0, |value| value.reserved_bytes),
            remaining_bytes: snapshot.and_then(|value| value.remaining_bytes).unwrap_or(
                if config.enabled {
                    config.limit_bytes
                } else {
                    0
                },
            ),
            blocked: snapshot.is_some_and(|value| value.blocked),
            window_starts_at_epoch_ms: snapshot
                .and_then(|value| value.window_start)
                .map(|value| value.timestamp_millis() as f64),
            window_ends_at_epoch_ms: snapshot
                .and_then(|value| value.window_end)
                .map(|value| value.timestamp_millis() as f64),
            timezone_name: snapshot
                .map(|value| value.timezone.clone())
                .unwrap_or(fallback_timezone),
        }
    }
}

/// The live usage of a download allowance in its current window.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct DownloadQuotaUsage {
    pub lifetime_bytes: u64,
    pub used_bytes: u64,
    pub reserved_bytes: u64,
    /// What is left in this window, or null when there is no allowance.
    pub remaining_bytes: Option<u64>,
    pub blocked: bool,
    pub window_starts_at_epoch_ms: Option<f64>,
    pub window_ends_at_epoch_ms: Option<f64>,
    pub timezone_name: String,
}

impl From<&ServerDownloadQuotaSnapshot> for DownloadQuotaUsage {
    fn from(value: &ServerDownloadQuotaSnapshot) -> Self {
        Self {
            lifetime_bytes: value.lifetime_bytes,
            used_bytes: value.used_bytes,
            reserved_bytes: value.reserved_bytes,
            remaining_bytes: value.remaining_bytes,
            blocked: value.blocked,
            window_starts_at_epoch_ms: value
                .window_start
                .map(|value| value.timestamp_millis() as f64),
            window_ends_at_epoch_ms: value
                .window_end
                .map(|value| value.timestamp_millis() as f64),
            timezone_name: value.timezone.clone(),
        }
    }
}

#[derive(Debug, Clone, InputObject)]
pub struct ServerDownloadQuotaInput {
    #[graphql(default = false)]
    pub enabled: bool,
    #[graphql(default = 0)]
    pub limit_bytes: u64,
    #[graphql(default)]
    pub period: ServerDownloadQuotaPeriodGql,
    #[graphql(default = 0)]
    pub reset_time_minutes_local: u16,
    #[graphql(default)]
    pub weekly_reset_weekday: ServerDownloadQuotaWeekdayGql,
    #[graphql(default = 1)]
    pub monthly_reset_day: u8,
}

impl TryFrom<ServerDownloadQuotaInput> for ServerDownloadQuotaConfig {
    type Error = DownloadLimitsFault;

    fn try_from(value: ServerDownloadQuotaInput) -> Result<Self, Self::Error> {
        let config = value.config();
        match config.fault() {
            Some(fault) => Err(DownloadLimitsFault::Quota(fault)),
            None => Ok(config),
        }
    }
}

impl ServerDownloadQuotaInput {
    // The quota as entered, for a holder that checks the bounds itself.
    pub fn config(self) -> ServerDownloadQuotaConfig {
        ServerDownloadQuotaConfig {
            enabled: self.enabled,
            limit_bytes: self.limit_bytes,
            period: self.period.into(),
            reset_time_minutes_local: self.reset_time_minutes_local,
            weekly_reset_weekday: self.weekly_reset_weekday.into(),
            monthly_reset_day: self.monthly_reset_day,
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct AdoptableTlsNameMismatchCertificate {
    pub der_base64: String,
    pub sha256_fingerprint: String,
    /// Hostnames the certificate is issued for: its DNS alternative names, or
    /// its common name when it has none.
    pub names: Vec<String>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct LegConnectionTest {
    pub position: usize,
    pub success: bool,
    pub message: String,
    pub latency_ms: Option<u64>,
}

#[ComplexObject]
impl crate::servers::types::Server {
    async fn route(&self, ctx: &Context<'_>) -> Result<crate::networking::RouteGql> {
        let db = ctx.data::<Database>()?.clone();
        let id = self.id;
        Ok(spawn_blocking_db("network.consumer_route", move || {
            db.proxy_routing_policy(Consumer::Server(id))
        })
        .await?
        .into())
    }
    #[graphql(deprecation = "Use route for the full route; routing is the first-leg projection.")]
    async fn routing(&self, ctx: &Context<'_>) -> Result<RoutingPolicyGql> {
        policy_for(ctx, Consumer::Server(self.id)).await
    }
    async fn routing_status(&self, ctx: &Context<'_>) -> Result<RoutingStatus> {
        status_for(ctx, Consumer::Server(self.id))
    }
    /// The route the server's posts leave on, or null when it posts on its
    /// download route.
    async fn posting_route(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<crate::networking::RouteGql>> {
        posting_route_for(ctx, self.id).await
    }
    #[graphql(
        deprecation = "Use postingRoute for the full route; postingRouting is the first-leg projection."
    )]
    async fn posting_routing(&self, ctx: &Context<'_>) -> Result<Option<RoutingPolicyGql>> {
        posting_policy_for(ctx, self.id).await
    }
    /// The posting route's state, or null when the server posts on its
    /// download route.
    async fn posting_routing_status(&self, ctx: &Context<'_>) -> Result<Option<RoutingStatus>> {
        posting_status_for(ctx, self.id)
    }
}

#[ComplexObject]
impl crate::servers::types::ServerDetails {
    async fn route(&self, ctx: &Context<'_>) -> Result<crate::networking::RouteGql> {
        let db = ctx.data::<Database>()?.clone();
        let id = self.id;
        Ok(spawn_blocking_db("network.consumer_route", move || {
            db.proxy_routing_policy(Consumer::Server(id))
        })
        .await?
        .into())
    }
    #[graphql(deprecation = "Use route for the full route; routing is the first-leg projection.")]
    async fn routing(&self, ctx: &Context<'_>) -> Result<RoutingPolicyGql> {
        policy_for(ctx, Consumer::Server(self.id)).await
    }
    async fn routing_status(&self, ctx: &Context<'_>) -> Result<RoutingStatus> {
        status_for(ctx, Consumer::Server(self.id))
    }
    /// The route the server's posts leave on, or null when it posts on its
    /// download route.
    async fn posting_route(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<crate::networking::RouteGql>> {
        posting_route_for(ctx, self.id).await
    }
    #[graphql(
        deprecation = "Use postingRoute for the full route; postingRouting is the first-leg projection."
    )]
    async fn posting_routing(&self, ctx: &Context<'_>) -> Result<Option<RoutingPolicyGql>> {
        posting_policy_for(ctx, self.id).await
    }
    /// The posting route's state, or null when the server posts on its
    /// download route.
    async fn posting_routing_status(&self, ctx: &Context<'_>) -> Result<Option<RoutingStatus>> {
        posting_status_for(ctx, self.id)
    }
}

#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct Server {
    pub id: u32,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub connections: u16,
    pub active: bool,
    pub supports_pipelining: bool,
    pub priority: u32,
    pub backfill: bool,
    pub retention_days: u32,
    pub max_download_speed: u64,
    pub download_quota: ServerDownloadQuota,
    pub tls_ca_cert: Option<String>,
    pub tls_name_mismatch_certificate_fingerprint: Option<String>,
    /// IANA name of the TLS suite negotiated at the last successful save-time probe.
    pub tls_cipher_suite: Option<String>,
    /// Whether that server follows the client's cipher order (null when unknown).
    pub tls_honors_client_cipher_order: Option<bool>,
    /// Whether the operator allows posting to this server. Posting also
    /// needs `posting.enabled` on.
    pub posting_allowed: bool,
}

impl Server {
    pub fn from_config(
        s: &weaver_server_core::servers::ServerConfig,
        snapshot: Option<&ServerDownloadQuotaSnapshot>,
    ) -> Self {
        Self {
            id: s.id,
            host: s.host.clone(),
            port: s.port,
            tls: s.tls,
            connections: s.connections,
            active: s.active,
            supports_pipelining: s.supports_pipelining,
            priority: s.priority,
            backfill: s.backfill,
            retention_days: s.retention_days,
            max_download_speed: s.max_download_speed,
            download_quota: ServerDownloadQuota::from_config(&s.download_quota, snapshot),
            tls_ca_cert: s.tls_ca_cert.as_ref().map(|p| p.display().to_string()),
            tls_name_mismatch_certificate_fingerprint: certificate_fingerprint(
                s.tls_name_mismatch_certificate_der.as_deref(),
            ),
            tls_cipher_suite: None,
            tls_honors_client_cipher_order: None,
            posting_allowed: s.posting_allowed,
        }
    }

    pub fn with_tls_diagnostics(
        mut self,
        diagnostics: Option<&weaver_server_core::servers::ServerTlsDiagnostics>,
    ) -> Self {
        if let Some(diagnostics) = diagnostics {
            self.tls_cipher_suite = Some(diagnostics.cipher_suite.clone());
            self.tls_honors_client_cipher_order = diagnostics.honors_client_cipher_order;
        }
        self
    }
}

impl From<&weaver_server_core::servers::ServerConfig> for Server {
    fn from(s: &weaver_server_core::servers::ServerConfig) -> Self {
        Self::from_config(s, None)
    }
}

#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct ServerDetails {
    pub id: u32,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: Option<String>,
    pub connections: u16,
    pub active: bool,
    pub supports_pipelining: bool,
    pub priority: u32,
    pub backfill: bool,
    pub retention_days: u32,
    pub max_download_speed: u64,
    pub download_quota: ServerDownloadQuota,
    pub tls_ca_cert: Option<String>,
    pub tls_name_mismatch_certificate_der_base64: Option<String>,
    pub tls_name_mismatch_certificate_fingerprint: Option<String>,
    /// IANA name of the TLS suite negotiated at the last successful save-time probe.
    pub tls_cipher_suite: Option<String>,
    /// Whether that server follows the client's cipher order (null when unknown).
    pub tls_honors_client_cipher_order: Option<bool>,
    /// Whether the operator allows posting to this server. Posting also
    /// needs `posting.enabled` on.
    pub posting_allowed: bool,
}

impl ServerDetails {
    pub fn from_config(
        s: &weaver_server_core::servers::ServerConfig,
        snapshot: Option<&ServerDownloadQuotaSnapshot>,
    ) -> Self {
        Self {
            id: s.id,
            host: s.host.clone(),
            port: s.port,
            tls: s.tls,
            username: s.username.clone(),
            connections: s.connections,
            active: s.active,
            supports_pipelining: s.supports_pipelining,
            priority: s.priority,
            backfill: s.backfill,
            retention_days: s.retention_days,
            max_download_speed: s.max_download_speed,
            download_quota: ServerDownloadQuota::from_config(&s.download_quota, snapshot),
            tls_ca_cert: s.tls_ca_cert.as_ref().map(|p| p.display().to_string()),
            tls_name_mismatch_certificate_der_base64: s
                .tls_name_mismatch_certificate_der
                .as_ref()
                .map(|der| base64::engine::general_purpose::STANDARD.encode(der)),
            tls_name_mismatch_certificate_fingerprint: certificate_fingerprint(
                s.tls_name_mismatch_certificate_der.as_deref(),
            ),
            tls_cipher_suite: None,
            tls_honors_client_cipher_order: None,
            posting_allowed: s.posting_allowed,
        }
    }

    pub fn with_tls_diagnostics(
        mut self,
        diagnostics: Option<&weaver_server_core::servers::ServerTlsDiagnostics>,
    ) -> Self {
        if let Some(diagnostics) = diagnostics {
            self.tls_cipher_suite = Some(diagnostics.cipher_suite.clone());
            self.tls_honors_client_cipher_order = diagnostics.honors_client_cipher_order;
        }
        self
    }
}

impl From<&weaver_server_core::servers::ServerConfig> for ServerDetails {
    fn from(s: &weaver_server_core::servers::ServerConfig) -> Self {
        Self::from_config(s, None)
    }
}

#[derive(Debug, InputObject)]
pub struct ServerInput {
    pub routing: Option<crate::proxies::RoutingPolicyInput>,
    pub route: Option<crate::networking::RouteInput>,
    /// The route the server's posts leave on, as `routing` gives the download
    /// route. Omitted keeps the saved posting route; null deletes it, and the
    /// server then posts on its download route.
    pub posting_routing: graphql_turbo::MaybeUndefined<crate::proxies::RoutingPolicyInput>,
    /// The posting route in full, as `route` gives the download route.
    /// Omitted keeps the saved posting route; null deletes it.
    pub posting_route: graphql_turbo::MaybeUndefined<crate::networking::RouteInput>,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: Option<String>,
    pub password: Option<String>,
    pub connections: u16,
    #[graphql(default = true)]
    pub active: bool,
    #[graphql(default = 0)]
    pub priority: u16,
    /// Backfill servers only serve articles the fill tier is missing.
    #[graphql(default = false)]
    pub backfill: bool,
    /// Days of retention this server holds (0 = unlimited).
    #[graphql(default = 0)]
    pub retention_days: u32,
    /// Aggregate bytes/second for this server. Omitted updates preserve the value.
    pub max_download_speed: Option<u64>,
    /// Hard BODY-byte quota. Omitted updates preserve the current policy.
    pub download_quota: Option<ServerDownloadQuotaInput>,
    pub tls_ca_cert: Option<String>,
    /// Base64 DER for one explicitly adopted certificate used only after a
    /// normal hostname-verification failure.
    pub tls_name_mismatch_certificate_der_base64: Option<String>,
    /// Whether the operator allows posting to this server. Omitted, an
    /// update keeps the stored value and an add is false.
    pub posting_allowed: Option<bool>,
}

/// How far away a server answers, in words. Descriptive: the download depth is
/// chosen automatically and needs no operator input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "LatencyBand")]
pub enum LatencyBandGql {
    Good,
    Moderate,
    Slow,
}

impl From<LatencyBand> for LatencyBandGql {
    fn from(band: LatencyBand) -> Self {
        match band {
            LatencyBand::Good => Self::Good,
            LatencyBand::Moderate => Self::Moderate,
            LatencyBand::Slow => Self::Slow,
        }
    }
}
