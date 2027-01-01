// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;

use base64::Engine;
use graphql_turbo::{Context, Result};
use tracing::info;
use weaver_server_core::runtime::rebuild_nntp_from_config;
use weaver_server_core::servers::persistence::ServersPersistenceQueries;
use weaver_server_core::servers::queries::ServersQueries;
use weaver_server_core::servers::service::SERVER_MUTATION_GUARD;
use weaver_server_core::servers::tls_diagnostics::ServersTlsDiagnosticsQueries;
use weaver_server_core::servers::{ServerConnectivityResult, ServerTlsDiagnostics};
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::{Database, SchedulerHandle};

use crate::routes::refresh;
use weaver_server_api_core::auth::graphql_error;
use weaver_server_api_core::observability::{
    persist_then_update_config, spawn_blocking_db, with_timed_config_read,
};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::servers::types::ServerInput;

// Saves a server under the next id and puts it in the settings. The caller
// holds the server mutation lock and the proxy runtime's, and reloads the
// routes and the NNTP runtime once everything it saves is saved.
pub async fn store_new_server(
    ctx: &Context<'_>,
    normalized: &NormalizedServerInput,
    routing: Option<weaver_server_core::proxies::RoutingPolicy>,
    posting: weaver_server_core::servers::persistence::PostingRouteChange,
    probe: Option<&ServerConnectivityResult>,
) -> Result<(
    weaver_server_core::servers::ServerConfig,
    Option<ServerTlsDiagnostics>,
)> {
    let config = ctx.data::<SharedConfig>()?;
    let handle = ctx.data::<SchedulerHandle>()?;
    let db = ctx.data::<Database>()?;
    let id = {
        let db = db.clone();
        spawn_blocking_db("servers.mutation.add_server.next_id", move || {
            db.next_server_id()
        })
        .await?
    };

    let mut server = normalized.as_runtime_server_config(id);
    server.supports_pipelining = probe
        .as_ref()
        .is_some_and(|result| result.supports_pipelining);
    note_probe_first_byte_latency(handle, id, probe);

    let added = {
        let persisted_server = server.clone();
        let db = db.clone();
        let persist = async move {
            spawn_blocking_db("servers.mutation.add_server.persist", move || {
                db.insert_server_with_routing(&persisted_server, routing.as_ref(), &posting)
            })
            .await
        };
        persist_then_update_config(
            config,
            "servers.mutation.add_server.apply",
            persist,
            move |cfg| {
                if let Some(existing) = cfg
                    .servers
                    .iter_mut()
                    .find(|candidate| candidate.id == server.id)
                {
                    *existing = server.clone();
                    existing.clone()
                } else {
                    cfg.servers.push(server.clone());
                    server.clone()
                }
            },
        )
        .await?
    };

    let tls_diagnostics = persist_tls_diagnostics(db, id, probe).await?;
    info!(id, "server added");
    // A removed server may have had this id; the ledger counts it as this
    // server from here on.
    if let Some(recorder) = usage_recorder(ctx) {
        recorder.reuse_server_id(id);
    }
    Ok((added, tls_diagnostics))
}

/// The server a login is for: its host whatever its case, its port and its
/// user name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ServerIdentity {
    host: String,
    port: u16,
    username: Option<String>,
}

impl ServerIdentity {
    pub fn new(host: &str, port: u16, username: Option<&str>) -> Self {
        Self {
            host: normalize_server_host(host).to_lowercase(),
            port,
            username: normalize_optional_string(username.map(str::to_owned)),
        }
    }

    pub fn of(server: &weaver_server_core::servers::ServerConfig) -> Self {
        Self::new(&server.host, server.port, server.username.as_deref())
    }
}

/// What adding one of several servers came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerAddition {
    Added,
    AlreadySaved,
    /// The input is not a server that can be saved.
    Refused,
}

/// Adds servers without testing them, one outcome for each input in order. A
/// server saved under the same identity is left as it is. The routes and the
/// NNTP runtime are reloaded once, after the last.
pub async fn add_untested_servers(
    ctx: &Context<'_>,
    inputs: Vec<ServerInput>,
) -> Result<Vec<ServerAddition>> {
    let config = ctx.data::<SharedConfig>()?;
    let handle = ctx.data::<SchedulerHandle>()?;
    let _mutation_guard = SERVER_MUTATION_GUARD.lock().await;
    let proxy_runtime = handle.proxy_runtime();
    let _proxy_guard = match &proxy_runtime {
        Some(runtime) => Some(runtime.mutations.lock().await),
        None => None,
    };
    let mut saved = with_timed_config_read(
        config,
        "servers.mutation.add_untested_servers.saved",
        |cfg| {
            cfg.servers
                .iter()
                .map(ServerIdentity::of)
                .collect::<std::collections::HashSet<_>>()
        },
    )
    .await;

    let mut last_added = None;
    let stored = async {
        let mut outcomes = Vec::with_capacity(inputs.len());
        for input in inputs {
            let Ok(normalized) = NormalizedServerInput::from_input(input, None) else {
                outcomes.push(ServerAddition::Refused);
                continue;
            };
            if !saved.insert(ServerIdentity::new(
                &normalized.host,
                normalized.port,
                normalized.username.as_deref(),
            )) {
                outcomes.push(ServerAddition::AlreadySaved);
                continue;
            }
            let (added, _) = store_new_server(
                ctx,
                &normalized,
                None,
                weaver_server_core::servers::persistence::PostingRouteChange::Keep,
                None,
            )
            .await?;
            last_added = Some(added.id);
            outcomes.push(ServerAddition::Added);
        }
        Ok(outcomes)
    }
    .await;
    // The servers saved before a failure are put in force too.
    if let Some(id) = last_added {
        refresh(ctx).await?;
        activate_nntp_runtime("add_untested_servers", id, config, handle).await?;
    }
    stored
}

pub async fn activate_nntp_runtime(
    operation: &'static str,
    server_id: u32,
    config: &SharedConfig,
    handle: &SchedulerHandle,
) -> Result<()> {
    let activation = rebuild_nntp_from_config(config, handle).await.map_err(|error| {
        graphql_error(
            RefusalCode::Internal,
            format!(
                "server setting was saved, but the runtime remains on the prior NNTP generation; retry the change or restart Weaver ({error})"
            ),
        )
    })?;
    info!(
        operation,
        server_id,
        runtime_generation = activation.generation,
        configured_connections = activation.configured_connections,
        "server change activated in NNTP runtime"
    );
    Ok(())
}

#[derive(Clone)]
pub struct NormalizedServerInput {
    host: String,
    port: u16,
    tls: bool,
    username: Option<String>,
    password: Option<String>,
    connections: u16,
    pub active: bool,
    priority: u16,
    backfill: bool,
    retention_days: u32,
    max_download_speed: u64,
    download_quota: weaver_server_core::servers::ServerDownloadQuotaConfig,
    tls_ca_cert: Option<PathBuf>,
    tls_name_mismatch_certificate_der: Option<Vec<u8>>,
    posting_allowed: bool,
}

// Why a server's settings were not taken as entered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ServerRefused {
    #[error("server host must not be empty")]
    HostEmpty,
    #[error("server max download speed exceeds database range")]
    SpeedOutOfRange,
    #[error("{0}")]
    Quota(weaver_server_core::servers::DownloadLimitsFault),
    #[error("a hostname-mismatch TLS certificate requires TLS to be enabled")]
    CertificateWithoutTls,
    #[error("adopted TLS certificate must be base64-encoded DER")]
    CertificateNotBase64,
    #[error("adopted TLS certificate must be between 1 and 65536 bytes")]
    CertificateSize,
}

impl NormalizedServerInput {
    pub fn from_input(
        input: ServerInput,
        fallback: Option<&weaver_server_core::servers::ServerConfig>,
    ) -> std::result::Result<Self, ServerRefused> {
        let host = normalize_server_host(&input.host).to_string();
        if host.is_empty() {
            return Err(ServerRefused::HostEmpty);
        }

        let password = normalize_optional_string(input.password)
            .or_else(|| fallback.and_then(|server| server.password.clone()));
        // An update that leaves the username out keeps the stored one, as it
        // keeps the password; an empty one clears it.
        let username = match input.username {
            Some(username) => normalize_optional_string(Some(username)),
            None => fallback.and_then(|server| server.username.clone()),
        };
        let max_download_speed = input
            .max_download_speed
            .or_else(|| fallback.map(|server| server.max_download_speed))
            .unwrap_or(0);
        if max_download_speed > weaver_server_core::servers::MAX_PERSISTED_SERVER_DOWNLOAD_BYTES {
            return Err(ServerRefused::SpeedOutOfRange);
        }
        let download_quota = input
            .download_quota
            .map(weaver_server_core::servers::ServerDownloadQuotaConfig::try_from)
            .transpose()
            .map_err(ServerRefused::Quota)?
            .or_else(|| fallback.map(|server| server.download_quota.clone()))
            .unwrap_or_default();
        let tls_name_mismatch_certificate_der =
            decode_name_mismatch_certificate(input.tls_name_mismatch_certificate_der_base64)?;
        if !input.tls && tls_name_mismatch_certificate_der.is_some() {
            return Err(ServerRefused::CertificateWithoutTls);
        }

        Ok(Self {
            host,
            port: input.port,
            tls: input.tls,
            username,
            password,
            connections: input.connections,
            active: input.active,
            priority: input.priority,
            backfill: input.backfill,
            retention_days: input.retention_days,
            max_download_speed,
            download_quota,
            tls_ca_cert: normalize_optional_string(input.tls_ca_cert).map(PathBuf::from),
            tls_name_mismatch_certificate_der,
            // Left out, an update keeps what is stored and an add is off.
            posting_allowed: input
                .posting_allowed
                .or_else(|| fallback.map(|server| server.posting_allowed))
                .unwrap_or(false),
        })
    }

    pub fn same_connection_as(&self, server: &weaver_server_core::servers::ServerConfig) -> bool {
        self.active == server.active
            && self.host == server.host
            && self.port == server.port
            && self.tls == server.tls
            && self.username == server.username
            && self.password == server.password
            && self.tls_ca_cert == server.tls_ca_cert
            && self.tls_name_mismatch_certificate_der == server.tls_name_mismatch_certificate_der
    }

    pub fn as_runtime_server_config(&self, id: u32) -> weaver_server_core::servers::ServerConfig {
        weaver_server_core::servers::ServerConfig {
            id,
            host: self.host.clone(),
            port: self.port,
            tls: self.tls,
            username: self.username.clone(),
            password: self.password.clone(),
            connections: self.connections,
            active: self.active,
            supports_pipelining: false,
            pipelining_depth: None,
            priority: self.priority as u32,
            backfill: self.backfill,
            retention_days: self.retention_days,
            max_download_speed: self.max_download_speed,
            download_quota: self.download_quota.clone(),
            tls_ca_cert: self.tls_ca_cert.clone(),
            tls_name_mismatch_certificate_der: self.tls_name_mismatch_certificate_der.clone(),
            posting_allowed: self.posting_allowed,
        }
    }
}

// The data-used ledger's recorder, when the server runs one.
pub fn usage_recorder(
    ctx: &Context<'_>,
) -> Option<std::sync::Arc<weaver_server_core::operations::UsageRecorder>> {
    ctx.data_opt::<Option<std::sync::Arc<weaver_server_core::operations::UsageRecorder>>>()
        .and_then(Clone::clone)
}

// Hand a successful probe's first-byte latency to the download runtime, so a
// server the lanes have never fetched from starts at a depth that suits the
// distance instead of the shallowest rung.
pub fn note_probe_first_byte_latency(
    handle: &SchedulerHandle,
    server_id: u32,
    probe: Option<&ServerConnectivityResult>,
) {
    if let Some(latency_ms) = probe.and_then(|result| result.first_byte_latency_ms) {
        handle.note_server_probe_latency(server_id, std::time::Duration::from_millis(latency_ms));
    }
}

// Record what the save-time probe learned about this server's TLS suite.
// A TLS probe upserts the row, a plaintext probe clears it, and no probe
// (inactive server) leaves the stored facts untouched and returns them.
pub async fn persist_tls_diagnostics(
    db: &Database,
    server_id: u32,
    probe: Option<&ServerConnectivityResult>,
) -> Result<Option<ServerTlsDiagnostics>> {
    let db = db.clone();
    match probe {
        Some(result) => match result.tls_cipher_suite.clone() {
            Some(cipher_suite) => {
                let diagnostics = ServerTlsDiagnostics {
                    server_id,
                    cipher_suite,
                    honors_client_cipher_order: result.tls_honors_client_cipher_order,
                    probed_at: chrono::Utc::now(),
                };
                let persisted = diagnostics.clone();
                spawn_blocking_db("servers.mutation.tls_diagnostics.persist", move || {
                    db.upsert_server_tls_diagnostics(&persisted)
                })
                .await?;
                Ok(Some(diagnostics))
            }
            None => {
                spawn_blocking_db("servers.mutation.tls_diagnostics.clear", move || {
                    db.delete_server_tls_diagnostics(server_id)
                })
                .await?;
                Ok(None)
            }
        },
        None => Ok(
            spawn_blocking_db("servers.mutation.tls_diagnostics.load", move || {
                db.server_tls_diagnostics(server_id)
            })
            .await?,
        ),
    }
}

fn normalize_optional_string(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn decode_name_mismatch_certificate(
    value: Option<String>,
) -> std::result::Result<Option<Vec<u8>>, ServerRefused> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    let der = base64::engine::general_purpose::STANDARD
        .decode(value)
        .map_err(|_| ServerRefused::CertificateNotBase64)?;
    if der.is_empty() || der.len() > 64 * 1024 {
        return Err(ServerRefused::CertificateSize);
    }
    Ok(Some(der))
}

fn normalize_server_host(host: &str) -> &str {
    let host = host.trim();
    match host.split_once("://") {
        Some((scheme, remainder))
            if ["http", "https", "nntp", "nntps"]
                .iter()
                .any(|candidate| scheme.eq_ignore_ascii_case(candidate)) =>
        {
            remainder.trim_end_matches('/')
        }
        _ => host,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inactive_server_input() -> ServerInput {
        ServerInput {
            route: None,
            routing: None,
            posting_routing: graphql_turbo::MaybeUndefined::Undefined,
            posting_route: graphql_turbo::MaybeUndefined::Undefined,
            host: "news.example.com".to_string(),
            port: 119,
            tls: false,
            username: None,
            password: None,
            connections: 4,
            active: false,
            priority: 0,
            backfill: false,
            retention_days: 0,
            max_download_speed: None,
            download_quota: None,
            tls_ca_cert: None,
            tls_name_mismatch_certificate_der_base64: None,
            posting_allowed: None,
        }
    }

    #[test]
    fn normalization_accepts_common_server_scheme_prefixes() {
        for (host, expected) in [
            ("https://news.example.com", "news.example.com"),
            ("HTTP://news.example.com/", "news.example.com"),
            ("nntp://news.example.com", "news.example.com"),
            ("NNTPS://news.example.com/", "news.example.com"),
            (" news.example.com ", "news.example.com"),
            ("ftp://news.example.com/", "ftp://news.example.com/"),
        ] {
            let mut input = inactive_server_input();
            input.host = host.to_string();
            let normalized = NormalizedServerInput::from_input(input, None).unwrap();
            assert_eq!(normalized.host, expected, "input host {host}");
        }
    }

    #[test]
    fn normalization_requires_tls_for_an_adopted_name_mismatch_certificate() {
        let mut input = inactive_server_input();
        input.tls_name_mismatch_certificate_der_base64 = Some("AQID".to_string());

        let error = NormalizedServerInput::from_input(input, None)
            .err()
            .expect("a certificate exception without TLS must be rejected");
        assert_eq!(error, ServerRefused::CertificateWithoutTls);

        let mut input = inactive_server_input();
        input.tls = true;
        input.tls_name_mismatch_certificate_der_base64 = Some("AQID".to_string());
        let normalized = NormalizedServerInput::from_input(input, None)
            .expect("a TLS server may carry an adopted certificate");
        assert_eq!(
            normalized.tls_name_mismatch_certificate_der,
            Some(vec![1, 2, 3])
        );
    }

    #[test]
    fn normalization_rejects_malformed_adopted_name_mismatch_certificate() {
        let mut input = inactive_server_input();
        input.tls = true;
        input.tls_name_mismatch_certificate_der_base64 = Some("not base64".to_string());

        let error = NormalizedServerInput::from_input(input, None)
            .err()
            .expect("malformed certificate bytes must be rejected");
        assert_eq!(error, ServerRefused::CertificateNotBase64);
    }

    #[test]
    fn normalization_rejects_download_limits_outside_database_range() {
        let mut input = inactive_server_input();
        input.max_download_speed =
            Some(weaver_server_core::servers::MAX_PERSISTED_SERVER_DOWNLOAD_BYTES + 1);
        let error = NormalizedServerInput::from_input(input, None)
            .err()
            .expect("out-of-range speed should be rejected");
        assert_eq!(error, ServerRefused::SpeedOutOfRange);

        let mut input = inactive_server_input();
        input.download_quota = Some(
            weaver_server_api_types::servers::types::ServerDownloadQuotaInput {
                enabled: false,
                limit_bytes: weaver_server_core::servers::MAX_PERSISTED_SERVER_DOWNLOAD_BYTES + 1,
                period:
                    weaver_server_api_types::servers::types::ServerDownloadQuotaPeriodGql::OneTime,
                reset_time_minutes_local: 0,
                weekly_reset_weekday:
                    weaver_server_api_types::servers::types::ServerDownloadQuotaWeekdayGql::Mon,
                monthly_reset_day: 1,
            },
        );
        let error = NormalizedServerInput::from_input(input, None)
            .err()
            .expect("out-of-range quota should be rejected");
        assert!(matches!(error, ServerRefused::Quota(_)), "{error}");
    }
}
