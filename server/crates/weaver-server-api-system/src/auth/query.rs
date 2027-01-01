// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api_core::observability::{spawn_blocking_with, state_error};

use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::{AdminGuard, ReadGuard};
use weaver_server_api_types::auth::types::ApiKey;
use weaver_server_core::auth::api_keys::AuthApiKeysQueries;
use weaver_server_core::security::AccessMode;
use weaver_server_core::settings::queries::SettingsQueries;

// What the settings table holds of the access mode.
enum StoredAccessMode {
    Known(AccessMode),
    // Not a mode Weaver writes. Shown as it is stored, and never counted as
    // a choice the operator made.
    Unknown(String),
}

impl StoredAccessMode {
    fn parse(stored: String) -> Self {
        match AccessMode::parse_setting_value(&stored) {
            Some(mode) => Self::Known(mode),
            None => Self::Unknown(stored),
        }
    }
}

// The browser policy `accessPolicy.mode` names.
enum ShownAccessMode {
    Stored(StoredAccessMode),
    // The environment sets the trusted networks, so no stored mode applies.
    Environment,
}

impl ShownAccessMode {
    fn into_wire(self) -> String {
        match self {
            Self::Stored(StoredAccessMode::Known(mode)) => mode.as_setting_value().to_string(),
            Self::Stored(StoredAccessMode::Unknown(stored)) => stored,
            Self::Environment => "env".to_string(),
        }
    }
}

#[derive(Default)]
pub struct AuthQuery;

#[Object]
impl AuthQuery {
    /// The scope this request runs with, so a client can tell what it may do
    /// before it tries. A caller trusted without a credential (loopback or a
    /// trusted network) is `ADMIN`. Read from the request, never the database.
    #[graphql(guard = "ReadGuard")]
    async fn caller_scope(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::auth::types::ApiKeyScope> {
        Ok((*ctx.data::<weaver_server_core::auth::CallerScope>()?).into())
    }

    /// The sign-in provider's settings.
    #[graphql(guard = "AdminGuard")]
    async fn oidc_settings(&self, ctx: &Context<'_>) -> Result<crate::auth::oidc::OidcSettings> {
        crate::auth::oidc::settings(ctx).await
    }

    /// Whether password sign-in asks for a one-time code.
    #[graphql(guard = "AdminGuard")]
    async fn one_time_code_status(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::auth::one_time_codes::OneTimeCodeStatus> {
        crate::auth::one_time_codes::status(ctx).await
    }

    /// The passkeys that sign in, newest first.
    #[graphql(guard = "AdminGuard")]
    async fn passkeys(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Passkeys per page: 50 when absent, at most 200.")] limit: Option<u32>,
        #[graphql(desc = "Passkeys to skip.")] offset: Option<u32>,
    ) -> Result<Vec<crate::auth::passkeys::Passkey>> {
        crate::auth::passkeys::list(ctx, limit, offset).await
    }

    /// Whether the page that asks can add a passkey: passkeys need `https` on
    /// a host name, or `localhost`.
    #[graphql(guard = "AdminGuard")]
    async fn passkeys_available(&self, ctx: &Context<'_>) -> bool {
        crate::auth::passkeys::available(ctx)
    }

    /// The apps linked with OAuth, newest first.
    #[graphql(guard = "AdminGuard")]
    async fn oauth_connected_apps(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Apps per page: 50 when absent, at most 200.")] limit: Option<u32>,
        #[graphql(desc = "Apps to skip.")] offset: Option<u32>,
    ) -> Result<Vec<crate::auth::oauth::OauthConnectedApp>> {
        crate::auth::oauth::connected_apps(ctx, limit, offset).await
    }

    /// Whether other devices may use this server, and the ones paired with it.
    #[graphql(guard = "AdminGuard")]
    async fn other_devices(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::auth::other_devices::OtherDevices> {
        crate::auth::other_devices::list(ctx).await
    }

    /// The registered app that asks to be linked. Refused unless
    /// `redirectUri` is one the app registered.
    #[graphql(guard = "AdminGuard")]
    async fn oauth_client(
        &self,
        ctx: &Context<'_>,
        client_id: String,
        redirect_uri: String,
    ) -> Result<crate::auth::oauth::OauthClient> {
        crate::auth::oauth::client(ctx, client_id, redirect_uri).await
    }

    /// Admin-facing auth status moved to query semantics.
    #[graphql(guard = "AdminGuard")]
    async fn admin_login_status(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::auth::types::LoginStatusResult> {
        let auth_cache = ctx
            .data::<weaver_server_core::auth::LoginAuthCache>()?
            .clone();
        Ok(match auth_cache.snapshot() {
            Some(creds) => weaver_server_api_types::auth::types::LoginStatusResult {
                enabled: true,
                username: Some(creds.username),
            },
            None => weaver_server_api_types::auth::types::LoginStatusResult {
                enabled: false,
                username: None,
            },
        })
    }
    /// The address Weaver is listening on, and whether it can be changed here.
    ///
    /// Exposed so the binding can be widened from the UI. That matters because
    /// the loopback default is always reachable from the machine Weaver runs
    /// on, which makes this the one place an operator can reliably get to —
    /// unlike a service unit, a shortcut's environment, or a file under
    /// Program Files.
    #[graphql(guard = "AdminGuard")]
    async fn http_bind_address(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::auth::types::HttpBindAddressStatus> {
        http_bind_address_status(ctx).await
    }

    /// The browser-admission policy: who gets in without a login.
    #[graphql(guard = "AdminGuard")]
    async fn access_policy(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::auth::types::AccessPolicyStatus> {
        use weaver_server_core::security::SETTING_ACCESS_MODE;

        let security = ctx.data::<weaver_server_core::security::RuntimeSecurityConfig>()?;
        let db = ctx.data::<weaver_server_core::Database>()?.clone();
        let stored_mode =
            spawn_blocking_with(move || db.get_setting(SETTING_ACCESS_MODE), state_error).await?;
        // Read before the default is applied: an install upgraded from a
        // version without this setting must be distinguishable from one whose
        // operator chose login-required, or the wizard could never know it has
        // something to ask.
        let stored_mode = stored_mode.map(StoredAccessMode::parse);
        let configured = security.authenticated_access_mode()
            || matches!(stored_mode, Some(StoredAccessMode::Known(_)));
        let mode = if security.authenticated_access_mode() {
            ShownAccessMode::Stored(StoredAccessMode::Known(AccessMode::LoginRequired))
        } else if security.trust_env_pinned {
            ShownAccessMode::Environment
        } else {
            ShownAccessMode::Stored(
                stored_mode.unwrap_or(StoredAccessMode::Known(AccessMode::LoginRequired)),
            )
        };

        Ok(weaver_server_api_types::auth::types::AccessPolicyStatus {
            mode: mode.into_wire(),
            trusted_networks: security
                .trusted_cidrs()
                .iter()
                .map(|network| network.to_string())
                .collect(),
            editable: !security.trust_env_pinned && !security.authenticated_access_mode(),
            env_pinned: security.trust_env_pinned,
            configured,
            strict_security: security.strict_security,
        })
    }

    /// Whether the MCP endpoint answers, and whether that can be changed here.
    #[graphql(guard = "AdminGuard")]
    async fn mcp_server(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::auth::types::McpServerStatus> {
        let security = ctx.data::<weaver_server_core::security::RuntimeSecurityConfig>()?;
        Ok(weaver_server_api_types::auth::types::McpServerStatus::of(
            security,
        ))
    }

    /// The effective browser network policy and a non-persistent draft
    /// validator for the accompanying network-access mutation.
    #[graphql(guard = "AdminGuard")]
    async fn network_access(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::auth::types::NetworkAccessStatus> {
        network_access_status(ctx).await
    }

    /// Validate and canonicalize a network draft without changing live policy
    /// or stored settings. The update mutation consumes this same input shape.
    #[graphql(guard = "AdminGuard")]
    async fn preview_network_access(
        &self,
        ctx: &Context<'_>,
        input: weaver_server_api_types::auth::types::NetworkAccessInput,
    ) -> Result<weaver_server_api_types::auth::types::NetworkAccessPreview> {
        let security = ctx.data::<weaver_server_core::security::RuntimeSecurityConfig>()?;
        let bind_address = http_bind_address_status(ctx).await?;
        let request =
            ctx.data_opt::<weaver_server_api_types::auth::types::NetworkRequestSecurityContext>();
        weaver_server_api_types::auth::types::preview_network_access(
            &input,
            security,
            &bind_address,
            request,
        )
    }

    /// List all API keys (without raw key values).
    #[graphql(guard = "AdminGuard")]
    async fn api_keys(&self, ctx: &Context<'_>) -> Result<Vec<ApiKey>> {
        let db = ctx.data::<weaver_server_core::Database>()?;
        let db = db.clone();
        let rows = spawn_blocking_with(move || db.list_api_keys(), state_error).await?;
        Ok(rows.into_iter().map(ApiKey::from).collect())
    }
}

pub(crate) async fn http_bind_address_status(
    ctx: &Context<'_>,
) -> Result<weaver_server_api_types::auth::types::HttpBindAddressStatus> {
    use weaver_server_core::security::SETTING_HTTP_BIND_ADDRESS;

    let security = ctx.data::<weaver_server_core::security::RuntimeSecurityConfig>()?;
    let auth_cache = ctx
        .data::<weaver_server_core::auth::LoginAuthCache>()?
        .clone();
    let db = ctx.data::<weaver_server_core::Database>()?.clone();
    let stored = spawn_blocking_with(
        move || db.get_setting(SETTING_HTTP_BIND_ADDRESS),
        state_error,
    )
    .await?
    .map(|value| value.trim().to_string())
    .filter(|value| !value.is_empty());
    let editable = security.bind_address_source.is_editable();
    let (pending, restart_required) = weaver_server_api_types::auth::types::pending_bind_state(
        security.http_bind_address,
        stored.as_deref(),
        editable,
    );
    Ok(
        weaver_server_api_types::auth::types::HttpBindAddressStatus {
            address: security.http_bind_address.to_string(),
            stored_address: stored,
            source: security.bind_address_source.into(),
            editable,
            exposed_without_login: weaver_server_api_types::auth::types::exposed_without_login(
                auth_cache.snapshot().is_some(),
                pending,
            ),
            restart_required,
            bind_fallback: security.bind_fallback.clone(),
        },
    )
}

pub(crate) async fn network_access_status(
    ctx: &Context<'_>,
) -> Result<weaver_server_api_types::auth::types::NetworkAccessStatus> {
    let security = ctx.data::<weaver_server_core::security::RuntimeSecurityConfig>()?;
    let bind_address = http_bind_address_status(ctx).await?;
    let request =
        ctx.data_opt::<weaver_server_api_types::auth::types::NetworkRequestSecurityContext>();
    Ok(weaver_server_api_types::auth::types::NetworkAccessStatus {
        proxies_editable: security.authenticated_access_mode() && !security.proxies_env_pinned(),
        proxies_env_pinned: security.proxies_env_pinned(),
        proxies_source: if security.proxies_env_pinned() {
            weaver_server_api_types::auth::types::NetworkAccessSource::Environment
        } else {
            weaver_server_api_types::auth::types::NetworkAccessSource::Stored
        },
        authenticated_access: security.authenticated_access_mode(),
        legacy_compatibility: !security.authenticated_access_mode(),
        trusted_networks: security
            .trusted_cidrs()
            .iter()
            .map(ToString::to_string)
            .collect(),
        trusted_proxies: security
            .trusted_proxies()
            .iter()
            .map(ToString::to_string)
            .collect(),
        trusted_networks_source: if security.trust_env_pinned {
            weaver_server_api_types::auth::types::NetworkAccessSource::Environment
        } else {
            weaver_server_api_types::auth::types::NetworkAccessSource::Stored
        },
        editable: !security.trust_env_pinned,
        env_pinned: security.trust_env_pinned,
        remembered_policy_valid: security.remembered_policy_valid(),
        current_client: weaver_server_api_types::auth::types::network_client_diagnostics(
            security, request,
        ),
        bind_address,
    })
}
