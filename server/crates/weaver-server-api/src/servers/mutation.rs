// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;
use weaver_server_core::servers::persistence::ServersPersistenceQueries;
use weaver_server_core::servers::queries::ServersQueries;
use weaver_server_core::servers::tls_diagnostics::ServersTlsDiagnosticsQueries;
use weaver_server_core::settings::SettingsSchedulesQueries;

use base64::Engine;
use graphql_turbo::{Context, Object, Result};
use tracing::info;

use crate::auth::{AdminGuard, graphql_error, invalid_input};
use crate::observability::{
    join_error, persist_then_update_config, spawn_blocking_db, with_timed_config_read,
    with_timed_config_write,
};
use crate::refusal_code::RefusalCode;
use crate::servers::query::load_tls_diagnostics_by_server;
use crate::servers::types::{Server, ServerInput, TestConnectionResult};
use crate::system::runtime::rebuild_nntp_from_config;
use weaver_server_core::servers::{ServerConnectivityResult, ServerTlsDiagnostics};
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::{Database, SchedulerHandle};

use weaver_server_core::servers::service::SERVER_MUTATION_GUARD;

#[derive(Default)]
pub(crate) struct ServersMutation;

#[Object]
impl ServersMutation {
    /// Add a new NNTP server.
    #[graphql(guard = "AdminGuard")]
    async fn add_server(&self, ctx: &Context<'_>, input: ServerInput) -> Result<Server> {
        let config = ctx.data::<SharedConfig>()?;
        let handle = ctx.data::<SchedulerHandle>()?;
        let policy = ctx.data::<std::sync::Arc<
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
        >>()?;
        let _mutation_guard = SERVER_MUTATION_GUARD.lock().await;
        let proxy_runtime = handle.proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let routing: Option<weaver_server_core::proxies::RoutingPolicy> =
            crate::networking::selected_policy(input.routing.clone(), input.route.clone())?;
        let route = crate::proxies::draft_route(
            ctx,
            weaver_server_core::proxies::Consumer::Server(0),
            crate::networking::selected_policy(input.routing.clone(), input.route.clone())?,
        )?;
        let posting = crate::networking::selected_posting(
            input.posting_routing.clone(),
            input.posting_route.clone(),
        )?;
        crate::proxies::validate_posting_route(ctx, &posting)?;
        let normalized = NormalizedServerInput::from_input(input, None)
            .map_err(|refused| invalid_input(refused.to_string()))?;

        let probe = validate_server_before_save(&normalized, &route).await?;

        let (added, tls_diagnostics) =
            store_new_server(ctx, &normalized, routing, posting, probe.as_ref()).await?;
        let id = added.id;

        crate::proxies::refresh(ctx).await?;
        activate_nntp_runtime("add_server", id, config, handle).await?;
        let snapshot = policy.snapshot(added.id);
        Ok(Server::from_config(&added, snapshot.as_ref())
            .with_tls_diagnostics(tls_diagnostics.as_ref()))
    }
    /// Update an existing NNTP server by ID.
    #[graphql(guard = "AdminGuard")]
    async fn update_server(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: ServerInput,
    ) -> Result<Server> {
        let config = ctx.data::<SharedConfig>()?;
        let handle = ctx.data::<SchedulerHandle>()?;
        let db = ctx.data::<Database>()?;
        let policy = ctx.data::<std::sync::Arc<
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
        >>()?;
        let _mutation_guard = SERVER_MUTATION_GUARD.lock().await;
        let proxy_runtime = handle.proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let routing: Option<weaver_server_core::proxies::RoutingPolicy> =
            crate::networking::selected_policy(input.routing.clone(), input.route.clone())?;
        let route = crate::proxies::draft_route(
            ctx,
            weaver_server_core::proxies::Consumer::Server(id),
            crate::networking::selected_policy(input.routing.clone(), input.route.clone())?,
        )?;
        let posting = crate::networking::selected_posting(
            input.posting_routing.clone(),
            input.posting_route.clone(),
        )?;
        crate::proxies::validate_posting_route(ctx, &posting)?;

        let existing =
            with_timed_config_read(config, "servers.mutation.update_server.existing", |cfg| {
                cfg.servers
                    .iter()
                    .find(|s| s.id == id)
                    .cloned()
                    .ok_or_else(|| {
                        graphql_error(RefusalCode::NotFound, format!("server {id} not found"))
                    })
            })
            .await?;
        let normalized = NormalizedServerInput::from_input(input, Some(&existing))
            .map_err(|refused| invalid_input(refused.to_string()))?;

        let routing_changed = routing.as_ref().is_some_and(|routing| {
            proxy_runtime.as_ref().is_some_and(|runtime| {
                *routing != runtime.policy(weaver_server_core::proxies::Consumer::Server(id))
            })
        });
        // Applying a route policy must not depend on the new routes being
        // reachable: removing direct access during an outage must still persist
        // and revoke existing direct streams. Endpoint/authentication changes
        // and activation retain their ordinary connection validation.
        let probe = if routing_changed && normalized.same_connection_as(&existing) {
            None
        } else {
            validate_server_before_save(&normalized, &route).await?
        };
        let mut server = normalized.as_runtime_server_config(id);
        server.supports_pipelining = probe
            .as_ref()
            .map_or(existing.supports_pipelining, |result| {
                result.supports_pipelining
            });
        // A proven depth belongs to a particular endpoint. Editing anything
        // else about the row keeps it; repointing the server discards it and
        // lets the lanes rediscover the depth of whatever is there now. The
        // depth is read back from the database because the download runtime
        // writes it there directly, leaving the in-memory config behind.
        server.pipelining_depth = if server.host == existing.host && server.port == existing.port {
            let db = db.clone();
            spawn_blocking_db(
                "servers.mutation.update_server.pipelining_depth",
                move || db.server_pipelining_depth(id),
            )
            .await?
        } else {
            None
        };
        note_probe_first_byte_latency(handle, id, probe.as_ref());

        {
            let db = db.clone();
            let persisted_server = server.clone();
            spawn_blocking_db("servers.mutation.update_server.persist", move || {
                db.update_server_with_routing(&persisted_server, routing.as_ref(), &posting)
            })
            .await?;
        }

        let updated =
            with_timed_config_write(config, "servers.mutation.update_server.apply", move |cfg| {
                if let Some(current) = cfg.servers.iter_mut().find(|candidate| candidate.id == id) {
                    *current = server.clone();
                    current.clone()
                } else {
                    cfg.servers.push(server.clone());
                    server.clone()
                }
            })
            .await;

        let tls_diagnostics = persist_tls_diagnostics(db, id, probe.as_ref()).await?;
        info!(id, "server updated");

        crate::proxies::refresh(ctx).await?;
        activate_nntp_runtime("update_server", id, config, handle).await?;
        let snapshot = policy.snapshot(updated.id);
        Ok(Server::from_config(&updated, snapshot.as_ref())
            .with_tls_diagnostics(tls_diagnostics.as_ref()))
    }
    /// Allows or refuses posting to one server, and changes nothing else of
    /// it: no connection test, and its routes, login and limits stay as they
    /// are. Posting still needs the posting switch on. Unknown id:
    /// `NOT_FOUND`.
    #[graphql(guard = "AdminGuard")]
    async fn set_server_posting_allowed(
        &self,
        ctx: &Context<'_>,
        id: u32,
        allowed: bool,
    ) -> Result<Server> {
        let config = ctx.data::<SharedConfig>()?;
        let handle = ctx.data::<SchedulerHandle>()?;
        let db = ctx.data::<Database>()?;
        let policy = ctx.data::<std::sync::Arc<
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
        >>()?;
        let _mutation_guard = SERVER_MUTATION_GUARD.lock().await;
        let found = {
            let db = db.clone();
            spawn_blocking_db(
                "servers.mutation.set_server_posting_allowed.persist",
                move || db.update_server_posting_allowed(id, allowed),
            )
            .await?
        };
        if !found {
            return Err(graphql_error(
                RefusalCode::NotFound,
                format!("server {id} not found"),
            ));
        }
        let updated = with_timed_config_write(
            config,
            "servers.mutation.set_server_posting_allowed.apply",
            move |cfg| {
                cfg.servers
                    .iter_mut()
                    .find(|candidate| candidate.id == id)
                    .map(|current| {
                        current.posting_allowed = allowed;
                        current.clone()
                    })
            },
        )
        .await
        .ok_or_else(|| graphql_error(RefusalCode::NotFound, format!("server {id} not found")))?;
        info!(id, allowed, "server posting allow changed");
        activate_nntp_runtime("set_server_posting_allowed", id, config, handle).await?;
        let tls_diagnostics = persist_tls_diagnostics(db, id, None).await?;
        let snapshot = policy.snapshot(updated.id);
        Ok(Server::from_config(&updated, snapshot.as_ref())
            .with_tls_diagnostics(tls_diagnostics.as_ref()))
    }
    /// Remove an NNTP server by ID.
    #[graphql(guard = "AdminGuard")]
    async fn remove_server(&self, ctx: &Context<'_>, id: u32) -> Result<Vec<Server>> {
        let removal = ServerRemoval {
            config: ctx.data::<SharedConfig>()?.clone(),
            handle: ctx.data::<SchedulerHandle>()?.clone(),
            db: ctx.data::<Database>()?.clone(),
            policy: std::sync::Arc::clone(ctx.data::<std::sync::Arc<
                weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
            >>()?),
            schedules: ctx
                .data_opt::<weaver_server_core::bandwidth::schedule::SharedSchedules>()
                .cloned(),
            recorder: usage_recorder(ctx),
        };
        // The removal runs in its own task: a request that goes away part way
        // leaves it to finish, so a server is never deleted with its config,
        // schedules and connections left behind.
        tokio::spawn(removal.run(id)).await.map_err(join_error)?
    }
    /// Reset this server's quota baseline without clearing lifetime usage.
    #[graphql(guard = "AdminGuard")]
    async fn reset_server_download_quota_usage(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<Server> {
        let config = ctx.data::<SharedConfig>()?;
        let db = ctx.data::<Database>()?;
        let policy = ctx
            .data::<std::sync::Arc<
                weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
            >>()?
            .clone();
        let _mutation_guard = SERVER_MUTATION_GUARD.lock().await;
        let server = with_timed_config_read(
            config,
            "servers.mutation.reset_server_download_quota_usage.server",
            |cfg| {
                cfg.servers
                    .iter()
                    .find(|server| server.id == id)
                    .cloned()
                    .ok_or_else(|| {
                        graphql_error(RefusalCode::NotFound, format!("server {id} not found"))
                    })
            },
        )
        .await?;
        let snapshot = spawn_blocking_db(
            "servers.mutation.reset_server_download_quota_usage.persist",
            move || policy.reset_usage(id),
        )
        .await?;
        let tls_diagnostics = persist_tls_diagnostics(db, id, None).await?;
        Ok(Server::from_config(&server, Some(&snapshot))
            .with_tls_diagnostics(tls_diagnostics.as_ref()))
    }
    /// Test a saved NNTP server using its decrypted persisted credentials.
    /// With `posting`, the test runs over the route the server posts on: its
    /// posting route, or its download route when it has none. The test logs
    /// in and never posts.
    #[graphql(guard = "AdminGuard")]
    async fn test_configured_server_connection(
        &self,
        ctx: &Context<'_>,
        id: u32,
        #[graphql(default = false)] posting: bool,
    ) -> Result<TestConnectionResult> {
        let proxy_runtime = ctx.data::<SchedulerHandle>()?.proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let config = ctx.data::<SharedConfig>()?;
        let server = with_timed_config_read(
            config,
            "servers.mutation.test_configured_server_connection.server",
            |cfg| {
                cfg.servers
                    .iter()
                    .find(|server| server.id == id)
                    .cloned()
                    .ok_or_else(|| {
                        graphql_error(RefusalCode::NotFound, format!("server {id} not found"))
                    })
            },
        )
        .await?;
        if posting {
            let runtime = crate::proxies::runtime(ctx)?;
            let post = weaver_server_core::proxies::Consumer::Post(id);
            let policy = if runtime.routes_consumer(post) {
                runtime.policy(post)
            } else {
                runtime.policy(weaver_server_core::proxies::Consumer::Server(id))
            };
            let route = crate::proxies::draft_route(ctx, post, Some(policy))?;
            return Ok(probe_through_route(&server, &route).await?.into());
        }
        let route = crate::proxies::draft_route(
            ctx,
            weaver_server_core::proxies::Consumer::Server(id),
            None,
        )?;
        let probe = probe_through_route(&server, &route).await?;
        if let Ok(handle) = ctx.data::<SchedulerHandle>() {
            note_probe_first_byte_latency(handle, id, Some(&probe));
        }
        Ok(probe.into())
    }

    /// Test connectivity to an NNTP server without saving it. With
    /// `posting`, the test runs over the input's posting route, or over its
    /// download route when the input gives none. The test logs in and never
    /// posts.
    #[graphql(guard = "AdminGuard")]
    async fn test_connection(
        &self,
        ctx: &Context<'_>,
        input: ServerInput,
        #[graphql(default = false)] posting: bool,
    ) -> Result<TestConnectionResult> {
        let proxy_runtime = ctx.data::<SchedulerHandle>()?.proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let download =
            crate::networking::selected_policy(input.routing.clone(), input.route.clone())?;
        let route = if posting {
            let policy = match crate::networking::selected_posting(
                input.posting_routing.clone(),
                input.posting_route.clone(),
            )? {
                weaver_server_core::servers::persistence::PostingRouteChange::Save(policy) => {
                    Some(policy)
                }
                _ => download,
            };
            crate::proxies::draft_route(
                ctx,
                weaver_server_core::proxies::Consumer::Post(0),
                policy,
            )?
        } else {
            crate::proxies::draft_route(
                ctx,
                weaver_server_core::proxies::Consumer::Server(0),
                download,
            )?
        };
        let normalized = match NormalizedServerInput::from_input(input, None) {
            Ok(normalized) => normalized,
            Err(refused) => {
                return Ok(TestConnectionResult {
                    legs: Vec::new(),
                    success: false,
                    message: refused.to_string(),
                    latency_ms: None,
                    first_byte_latency_ms: None,
                    first_byte_latency_band: None,
                    supports_pipelining: false,
                    adoptable_tls_name_mismatch_certificate: None,
                    tls_cipher_suite: None,
                    tls_honors_client_cipher_order: None,
                });
            }
        };

        Ok(
            probe_through_route(&normalized.as_runtime_server_config(0), &route)
                .await?
                .into(),
        )
    }

    // ── Categories ────────────────────────────────────────────────────
}

// Saves a server under the next id and puts it in the settings. The caller
// holds the server mutation lock and the proxy runtime's, and reloads the
// routes and the NNTP runtime once everything it saves is saved.
async fn store_new_server(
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
pub(crate) struct ServerIdentity {
    host: String,
    port: u16,
    username: Option<String>,
}

impl ServerIdentity {
    pub(crate) fn new(host: &str, port: u16, username: Option<&str>) -> Self {
        Self {
            host: normalize_server_host(host).to_lowercase(),
            port,
            username: normalize_optional_string(username.map(str::to_owned)),
        }
    }

    pub(crate) fn of(server: &weaver_server_core::servers::ServerConfig) -> Self {
        Self::new(&server.host, server.port, server.username.as_deref())
    }
}

/// What adding one of several servers came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServerAddition {
    Added,
    AlreadySaved,
    /// The input is not a server that can be saved.
    Refused,
}

/// Adds servers without testing them, one outcome for each input in order. A
/// server saved under the same identity is left as it is. The routes and the
/// NNTP runtime are reloaded once, after the last.
pub(crate) async fn add_untested_servers(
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
        crate::proxies::refresh(ctx).await?;
        activate_nntp_runtime("add_untested_servers", id, config, handle).await?;
    }
    stored
}

async fn activate_nntp_runtime(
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
struct NormalizedServerInput {
    host: String,
    port: u16,
    tls: bool,
    username: Option<String>,
    password: Option<String>,
    connections: u16,
    active: bool,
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
enum ServerRefused {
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
    fn from_input(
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

    fn same_connection_as(&self, server: &weaver_server_core::servers::ServerConfig) -> bool {
        self.active == server.active
            && self.host == server.host
            && self.port == server.port
            && self.tls == server.tls
            && self.username == server.username
            && self.password == server.password
            && self.tls_ca_cert == server.tls_ca_cert
            && self.tls_name_mismatch_certificate_der == server.tls_name_mismatch_certificate_der
    }

    fn as_runtime_server_config(&self, id: u32) -> weaver_server_core::servers::ServerConfig {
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
fn usage_recorder(
    ctx: &Context<'_>,
) -> Option<std::sync::Arc<weaver_server_core::operations::UsageRecorder>> {
    ctx.data_opt::<Option<std::sync::Arc<weaver_server_core::operations::UsageRecorder>>>()
        .and_then(Clone::clone)
}

// What removing a server touches, owned, so the removal can run in a task of
// its own.
struct ServerRemoval {
    config: SharedConfig,
    handle: SchedulerHandle,
    db: Database,
    policy:
        std::sync::Arc<weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry>,
    schedules: Option<weaver_server_core::bandwidth::schedule::SharedSchedules>,
    recorder: Option<std::sync::Arc<weaver_server_core::operations::UsageRecorder>>,
}

impl ServerRemoval {
    async fn run(self, id: u32) -> Result<Vec<Server>> {
        let Self {
            config,
            handle,
            db,
            policy,
            schedules,
            recorder,
        } = self;
        let _mutation_guard = SERVER_MUTATION_GUARD.lock().await;
        let proxy_runtime = handle.proxy_runtime();
        let _proxy_guard = match &proxy_runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };

        with_timed_config_read(&config, "servers.mutation.remove_server.validate", |cfg| {
            if cfg.servers.iter().any(|server| server.id == id) {
                Ok(())
            } else {
                Err(graphql_error(
                    RefusalCode::NotFound,
                    format!("server {id} not found"),
                ))
            }
        })
        .await?;

        {
            let policy = std::sync::Arc::clone(&policy);
            spawn_blocking_db("servers.mutation.remove_server.flush_usage", move || {
                policy.flush_usage()
            })
            .await?;
        }

        // Serialize schedule persistence and publication with schedule CRUD, so
        // an earlier save cannot republish rules for this deleted server.
        let mut schedules_guard = match &schedules {
            Some(schedules) => Some(schedules.write().await),
            None => None,
        };
        {
            // No data-used batch is written while the rows move, and what the
            // ledger still holds of this server follows them.
            let db = db.clone();
            let removal = spawn_blocking_db("servers.mutation.remove_server.persist", move || {
                let _usage_writes = recorder
                    .as_deref()
                    .map(weaver_server_core::operations::UsageRecorder::hold_writes_blocking);
                let removal = db.delete_server_at(id, chrono::Local::now())?;
                if removal.removed
                    && let Some(recorder) = &recorder
                {
                    recorder.retire_server(id, removal.kept_usage.as_deref());
                }
                Ok::<_, weaver_server_core::StateError>(removal)
            })
            .await?;
            if !removal.removed {
                return Err(graphql_error(
                    RefusalCode::NotFound,
                    format!("server {id} not found"),
                ));
            }
        }

        // The delete took this server's rules and speed limits out of what is
        // saved; publish that.
        if let Some(schedules) = schedules_guard.as_mut() {
            let db = db.clone();
            **schedules =
                spawn_blocking_db("servers.mutation.remove_server.schedules", move || {
                    db.list_schedules()
                })
                .await?;
        }
        drop(schedules_guard);

        let remaining = with_timed_config_write(
            &config,
            "servers.mutation.remove_server.apply",
            move |cfg| {
                cfg.servers.retain(|server| server.id != id);
                cfg.servers.clone()
            },
        )
        .await;

        info!(id, "server removed");

        crate::proxies::reload_routes(&handle).await?;
        activate_nntp_runtime("remove_server", id, &config, &handle).await?;
        let snapshots = policy
            .snapshots()
            .into_iter()
            .map(|snapshot| (snapshot.server_id, snapshot))
            .collect::<std::collections::HashMap<_, _>>();
        let tls_diagnostics = load_tls_diagnostics_by_server(&db).await;
        Ok(remaining
            .iter()
            .map(|server| {
                Server::from_config(server, snapshots.get(&server.id))
                    .with_tls_diagnostics(tls_diagnostics.get(&server.id))
            })
            .collect())
    }
}

// Hand a successful probe's first-byte latency to the download runtime, so a
// server the lanes have never fetched from starts at a depth that suits the
// distance instead of the shallowest rung.
fn note_probe_first_byte_latency(
    handle: &SchedulerHandle,
    server_id: u32,
    probe: Option<&ServerConnectivityResult>,
) {
    if let Some(latency_ms) = probe.and_then(|result| result.first_byte_latency_ms) {
        handle.note_server_probe_latency(server_id, std::time::Duration::from_millis(latency_ms));
    }
}

struct RoutedProbe {
    summary: ServerConnectivityResult,
    legs: Vec<crate::servers::types::LegConnectionTest>,
}
impl std::ops::Deref for RoutedProbe {
    type Target = ServerConnectivityResult;
    fn deref(&self) -> &Self::Target {
        &self.summary
    }
}
impl From<RoutedProbe> for TestConnectionResult {
    fn from(probe: RoutedProbe) -> Self {
        let mut result = Self::from(probe.summary);
        result.legs = probe.legs;
        result
    }
}

// Probe every draft leg without changing live selection or tunnel sessions.
fn probe_through_route<'a>(
    server: &'a weaver_server_core::servers::ServerConfig,
    route: &'a std::sync::Arc<weaver_server_core::proxies::DraftNetworkRoute>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RoutedProbe>> + Send + 'a>> {
    Box::pin(async move {
        let mut results = weaver_server_core::servers::probe_server_route(server, route)
            .await
            .map_err(|error| graphql_error(RefusalCode::ServerTestFailed, error.to_string()))?;
        let legs = results
            .iter()
            .enumerate()
            .map(
                |(position, result)| crate::servers::types::LegConnectionTest {
                    position,
                    success: result.success(),
                    message: result.message(),
                    latency_ms: result.latency_ms,
                },
            )
            .collect();
        let selected = results
            .iter()
            .position(ServerConnectivityResult::success)
            .unwrap_or(0);
        if results.is_empty() {
            return Err(graphql_error(
                RefusalCode::ServerTestFailed,
                "route has no legs to test",
            ));
        }
        Ok(RoutedProbe {
            summary: results.swap_remove(selected),
            legs,
        })
    })
}

// Probe an active server before it is saved. `None` means the server is
// inactive and no probe ran, so previously learned facts are kept.
async fn validate_server_before_save(
    input: &NormalizedServerInput,
    route: &std::sync::Arc<weaver_server_core::proxies::DraftNetworkRoute>,
) -> Result<Option<ServerConnectivityResult>> {
    if !input.active
        || (route.policy.legs.is_empty()
            && route.policy.proxy_ids.is_empty()
            && !route.policy.allow_direct)
    {
        return Ok(None);
    }

    let result = probe_through_route(&input.as_runtime_server_config(0), route).await?;
    if result.success() {
        Ok(Some(result.summary))
    } else {
        Err(probe_failed_error(&result))
    }
}

// A save refused because its probe failed. The certificate naming another
// host is its own code, so a form can offer that certificate for review
// without reading the sentence.
fn probe_failed_error(result: &ServerConnectivityResult) -> graphql_turbo::Error {
    let code = if result.certificate_names_another_host() {
        RefusalCode::TlsNameMismatch
    } else {
        RefusalCode::ServerTestFailed
    };
    graphql_error(
        code,
        format!("server connection test failed: {}", result.message()),
    )
}

// Record what the save-time probe learned about this server's TLS suite.
// A TLS probe upserts the row, a plaintext probe clears it, and no probe
// (inactive server) leaves the stored facts untouched and returns them.
async fn persist_tls_diagnostics(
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
    use std::sync::Arc;

    use tokio::sync::{RwLock, oneshot};

    use crate::observability::{persist_then_update_config, with_timed_config_read};

    use super::*;
    use weaver_server_core::servers::ConnectionFault;

    fn test_config() -> SharedConfig {
        Arc::new(RwLock::new(weaver_server_core::settings::Config {
            seeding: None,
            upload_cap: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: "/tmp/weaver".to_string(),
            hardware_profile: None,
            intermediate_dir: None,
            complete_dir: None,
            servers: vec![],
            categories: vec![],
            retry: None,
            bandwidth: Default::default(),
            cleanup_after_extract: None,
            delete_failed_job_files: None,
            history_retention_days: None,
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            watch_folder: weaver_server_core::watch_folder::WatchFolderConfig::default(),
            duplicate_policy: weaver_server_core::jobs::DuplicatePolicy::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        }))
    }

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
        input.download_quota = Some(crate::servers::types::ServerDownloadQuotaInput {
            enabled: false,
            limit_bytes: weaver_server_core::servers::MAX_PERSISTED_SERVER_DOWNLOAD_BYTES + 1,
            period: crate::servers::types::ServerDownloadQuotaPeriodGql::OneTime,
            reset_time_minutes_local: 0,
            weekly_reset_weekday: crate::servers::types::ServerDownloadQuotaWeekdayGql::Mon,
            monthly_reset_day: 1,
        });
        let error = NormalizedServerInput::from_input(input, None)
            .err()
            .expect("out-of-range quota should be rejected");
        assert!(matches!(error, ServerRefused::Quota(_)), "{error}");
    }

    #[tokio::test]
    async fn slow_persist_does_not_block_server_reads() {
        let config = test_config();
        let (release_tx, release_rx) = oneshot::channel();

        let update_task = tokio::spawn({
            let config = config.clone();
            async move {
                persist_then_update_config(
                    &config,
                    "tests.servers.persist_then_update",
                    async move {
                        release_rx.await.expect("release signal should arrive");
                        Ok(())
                    },
                    |cfg| {
                        cfg.servers.push(weaver_server_core::servers::ServerConfig {
                            id: 1,
                            host: "news.example.com".to_string(),
                            port: 563,
                            tls: true,
                            username: None,
                            password: None,
                            connections: 20,
                            active: true,
                            supports_pipelining: true,
                            pipelining_depth: None,
                            priority: 0,
                            backfill: false,
                            retention_days: 0,
                            max_download_speed: 0,
                            download_quota:
                                weaver_server_core::servers::ServerDownloadQuotaConfig::default(),
                            tls_ca_cert: None,
                            tls_name_mismatch_certificate_der: None,
                            posting_allowed: false,
                        });
                    },
                )
                .await
                .expect("server update should succeed");
            }
        });

        tokio::task::yield_now().await;

        let server_count =
            with_timed_config_read(&config, "tests.servers.read", |cfg| cfg.servers.len()).await;
        assert_eq!(server_count, 0);

        release_tx
            .send(())
            .expect("update task should still be waiting");
        update_task
            .await
            .expect("update task should finish cleanly");
    }

    // A save whose probe failed is SERVER_TEST_FAILED, and TLS_NAME_MISMATCH
    // only when the certificate on offer names another host; the sentence
    // is the probe's, as it stands.
    #[test]
    fn a_failed_save_probe_names_its_cause_by_code() {
        let code_and_message = |result: &ServerConnectivityResult| {
            let error = probe_failed_error(result).into_server_error(Default::default());
            let extensions = serde_json::to_value(error.extensions()).unwrap();
            (
                extensions["code"].as_str().unwrap().to_string(),
                error.message,
            )
        };

        let refused = ServerConnectivityResult::failed(ConnectionFault::NoLegs);
        assert_eq!(
            code_and_message(&refused),
            (
                "SERVER_TEST_FAILED".to_string(),
                "server connection test failed: route has no legs to test".to_string()
            )
        );

        let mut mismatch = ServerConnectivityResult::failed(ConnectionFault::NamesAnotherHost);
        mismatch.adoptable_tls_name_mismatch_certificate_der = Some(vec![1, 2, 3]);
        assert_eq!(
            code_and_message(&mismatch),
            (
                "TLS_NAME_MISMATCH".to_string(),
                "server connection test failed: We reached the server securely, but its certificate belongs to a different hostname. Review the certificate below only if you recognise this provider."
                    .to_string()
            )
        );
    }
}
