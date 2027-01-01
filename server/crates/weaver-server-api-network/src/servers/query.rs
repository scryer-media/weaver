// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_api_core::observability::with_timed_config_read;
use weaver_server_api_types::servers::types::Server;
use weaver_server_api_types::servers::types::ServerDetails;
use weaver_server_core::Database;
use weaver_server_core::servers::tls_diagnostics::ServersTlsDiagnosticsQueries;
use weaver_server_core::settings::SharedConfig;

#[derive(Default)]
pub struct ServersQuery;

#[Object]
impl ServersQuery {
    /// Return whether any NNTP servers are configured.
    async fn has_configured_servers(&self, ctx: &Context<'_>) -> Result<bool> {
        let config = ctx.data::<SharedConfig>()?;
        Ok(
            with_timed_config_read(config, "servers.query.has_configured_servers", |cfg| {
                !cfg.servers.is_empty()
            })
            .await,
        )
    }

    /// List all configured NNTP servers.
    #[graphql(guard = "AdminGuard")]
    async fn servers(&self, ctx: &Context<'_>) -> Result<Vec<Server>> {
        let config = ctx.data::<SharedConfig>()?;
        let db = ctx.data::<Database>()?;
        let policy = ctx.data::<std::sync::Arc<
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
        >>()?;
        let snapshots = policy
            .snapshots()
            .into_iter()
            .map(|snapshot| (snapshot.server_id, snapshot))
            .collect::<std::collections::HashMap<_, _>>();
        let tls_diagnostics = load_tls_diagnostics_by_server(db).await;
        Ok(
            with_timed_config_read(config, "servers.query.servers", |cfg| {
                cfg.servers
                    .iter()
                    .map(|server| {
                        Server::from_config(server, snapshots.get(&server.id))
                            .with_tls_diagnostics(tls_diagnostics.get(&server.id))
                    })
                    .collect()
            })
            .await,
        )
    }

    /// Load one configured NNTP server for editing.
    #[graphql(guard = "AdminGuard")]
    async fn server(&self, ctx: &Context<'_>, id: u32) -> Result<Option<ServerDetails>> {
        let config = ctx.data::<SharedConfig>()?;
        let policy = ctx.data::<std::sync::Arc<
            weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry,
        >>()?;
        let snapshot = policy.snapshot(id);
        let tls_diagnostics = {
            let db = ctx.data::<Database>()?.clone();
            weaver_server_api_core::observability::spawn_blocking_db(
                "servers.query.server.tls_diagnostics",
                move || db.server_tls_diagnostics(id),
            )
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(
                    server_id = id,
                    error = ?error.message,
                    "could not load server TLS diagnostics; loading the server without them"
                );
                None
            })
        };
        Ok(
            with_timed_config_read(config, "servers.query.server", |cfg| {
                cfg.servers
                    .iter()
                    .find(|server| server.id == id)
                    .map(|server| {
                        ServerDetails::from_config(server, snapshot.as_ref())
                            .with_tls_diagnostics(tls_diagnostics.as_ref())
                    })
            })
            .await,
        )
    }
}

/// TLS diagnostics decorate server rows; a failure to load them leaves the
/// rows undecorated instead of failing the list that carries them.
pub(crate) async fn load_tls_diagnostics_by_server(
    db: &Database,
) -> std::collections::HashMap<u32, weaver_server_core::servers::ServerTlsDiagnostics> {
    let db = db.clone();
    let rows = weaver_server_api_core::observability::spawn_blocking_db(
        "servers.query.tls_diagnostics",
        move || db.list_server_tls_diagnostics(),
    )
    .await;
    match rows {
        Ok(rows) => rows
            .into_iter()
            .map(|diagnostics| (diagnostics.server_id, diagnostics))
            .collect(),
        Err(error) => {
            tracing::warn!(
                error = ?error.message,
                "could not load server TLS diagnostics; listing servers without them"
            );
            std::collections::HashMap::new()
        }
    }
}
