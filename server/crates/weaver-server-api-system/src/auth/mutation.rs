// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Object, Result};
use tracing::info;
use weaver_server_core::auth::api_keys::AuthApiKeysQueries;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;

use crate::auth::oidc::{self, OidcProviderInput, OidcProviderTest, OidcSettings};
use crate::auth::one_time_codes::{self, OneTimeCodeEnrolment};
use crate::auth::passkeys::{self, Passkey, PasskeyRegistration};
use weaver_server_api_core::auth::guards::DeviceGuard;
use weaver_server_api_core::auth::{AdminGuard, FreshAdminGuard, graphql_error, invalid_input};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::auth::types::{ApiKey, ApiKeyScope, CreateApiKeyResult};
use weaver_server_core::Database;
use weaver_server_core::auth::{ApiKeyAuthRow, ApiKeyCache, ApiKeyRow, SigningKeys};
use weaver_server_core::auth::{generate_api_key, hash_api_key};

#[derive(Default)]
pub struct AuthMutation;

#[Object]
impl AuthMutation {
    /// Create a new API key. Returns the raw key (shown only once).
    #[graphql(guard = "FreshAdminGuard")]
    async fn create_api_key(
        &self,
        ctx: &Context<'_>,
        name: String,
        scope: ApiKeyScope,
    ) -> Result<CreateApiKeyResult> {
        let db = ctx.data::<Database>()?;
        let raw_key = generate_api_key();
        let key_hash = hash_api_key(&raw_key);
        let db = db.clone();
        let name_clone = name.clone();
        let id = spawn_blocking_with(
            move || db.insert_api_key(&name_clone, &key_hash, scope.into()),
            state_error,
        )
        .await?;
        ctx.data::<ApiKeyCache>()?.upsert(ApiKeyAuthRow {
            key_hash,
            id,
            scope: scope.into(),
        });

        info!(id, name = %name, scope = ?scope, "API key created");

        Ok(CreateApiKeyResult {
            key: ApiKey::from(ApiKeyRow {
                id,
                name,
                scope: scope.into(),
                created_at: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64,
                last_used_at: None,
            }),
            raw_key,
        })
    }
    /// Delete an API key by ID.
    #[graphql(guard = "FreshAdminGuard")]
    async fn delete_api_key(&self, ctx: &Context<'_>, id: i64) -> Result<Vec<ApiKey>> {
        let db = ctx.data::<Database>()?;
        let db = db.clone();
        let deleted = spawn_blocking_with(move || db.delete_api_key(id), state_error).await?;

        if deleted {
            ctx.data::<ApiKeyCache>()?.remove_by_id(id);
            info!(id, "API key deleted");
        }
        let db = ctx.data::<Database>()?.clone();
        let rows = spawn_blocking_with(move || db.list_api_keys(), state_error).await?;
        Ok(rows.into_iter().map(ApiKey::from).collect())
    }
    /// Set the address Weaver listens on, applied at the next restart.
    ///
    /// Refused when `WEAVER_HTTP_BIND_ADDRESS` is set, rather than stored and
    /// silently ignored: an operator who pinned the address in their
    /// deployment should be told their edit would not take effect, not left to
    /// discover it after a restart. An empty value clears the setting back to
    /// the loopback default.
    #[graphql(guard = "FreshAdminGuard")]
    async fn set_http_bind_address(&self, ctx: &Context<'_>, address: String) -> Result<bool> {
        use weaver_server_core::security::{
            BindAddressSource, RuntimeSecurityConfig, SETTING_HTTP_BIND_ADDRESS, ip_is_loopback,
            resolve_bind_address,
        };

        let security = ctx.data::<RuntimeSecurityConfig>()?;
        if matches!(security.bind_address_source, BindAddressSource::Environment) {
            return Err(graphql_error(
                RefusalCode::EnvPinned,
                "WEAVER_HTTP_BIND_ADDRESS is set in this deployment's environment, \
                 which takes precedence; change it there instead",
            ));
        }

        let trimmed = address.trim().to_string();
        // Syntactic validation through the same resolver startup uses. Note
        // what this does NOT promise: bindability. A syntactically valid
        // address this host cannot bind (a moved DHCP lease, a downed VPN
        // interface) is only discoverable by binding — which is why startup
        // falls back to loopback with a banner instead of refusing to start,
        // and why this mutation may accept a value the next boot cannot use.
        let (parsed, _) = resolve_bind_address(None, Some(trimmed.as_str()))
            .map_err(|error| graphql_error(RefusalCode::InvalidBindAddress, error.to_string()))?;

        // Refuse a combination strict security will refuse at the next boot,
        // rather than storing a time bomb: under WEAVER_STRICT_SECURITY=1 a
        // non-loopback bind without login makes startup fail.
        if security.strict_security && !trimmed.is_empty() && !ip_is_loopback(parsed) {
            let login_enabled = ctx
                .data::<weaver_server_core::auth::LoginAuthCache>()?
                .snapshot()
                .is_some();
            if !login_enabled {
                return Err(graphql_error(
                    RefusalCode::StrictSecurity,
                    "WEAVER_STRICT_SECURITY=1 refuses a non-loopback bind address while \
                     login is disabled; enable login first",
                ));
            }
        }

        let db = ctx.data::<weaver_server_core::Database>()?.clone();
        let stored = trimmed.clone();
        spawn_blocking_with(
            move || {
                if stored.is_empty() {
                    db.delete_setting(SETTING_HTTP_BIND_ADDRESS)
                } else {
                    db.set_setting(SETTING_HTTP_BIND_ADDRESS, &stored)
                }
            },
            state_error,
        )
        .await?;

        // The one mutation whose effect is invisible until a restart is the
        // one that most needs a log line when someone later asks why the
        // instance started listening somewhere new.
        if trimmed.is_empty() {
            info!("http bind address setting cleared; next restart binds loopback");
        } else {
            info!(address = %trimmed, "http bind address setting changed; applies at next restart");
        }

        Ok(true)
    }

    /// Turn the MCP endpoint on or off. Applies to the next request.
    ///
    /// Refused when `WEAVER_MCP_ENABLED` is set, rather than stored and
    /// silently overridden, as the bind address is.
    #[graphql(guard = "FreshAdminGuard")]
    async fn set_mcp_enabled(
        &self,
        ctx: &Context<'_>,
        enabled: bool,
    ) -> Result<weaver_server_api_types::auth::types::McpServerStatus> {
        use weaver_server_core::security::{
            ENV_MCP_ENABLED, RuntimeSecurityConfig, SETTING_MCP_ENABLED, StoredSwitch,
        };

        let security = ctx.data::<RuntimeSecurityConfig>()?;
        if security.mcp_enabled_env.is_some() {
            return Err(graphql_error(
                RefusalCode::EnvPinned,
                format!(
                    "{ENV_MCP_ENABLED} is set in this deployment's environment, which takes \
                 precedence; change it there instead"
                ),
            ));
        }
        let db = ctx.data::<Database>()?.clone();
        // Written and published as one step inside the blocking task: two
        // changes never interleave, a failed write leaves the endpoint as it
        // was, and a dropped request cannot leave a saved change unpublished.
        let saving = security.clone();
        spawn_blocking_with(
            move || {
                saving.save_stored_mcp_enabled(enabled, || {
                    db.set_setting(SETTING_MCP_ENABLED, StoredSwitch::stored(enabled))
                })
            },
            state_error,
        )
        .await?;
        info!(enabled, "MCP endpoint switch changed");
        Ok(weaver_server_api_types::auth::types::McpServerStatus::of(
            security,
        ))
    }

    /// Atomically update the authenticated browser policy and optional next
    /// listener address. Legacy access-policy mutations remain available for
    /// installations that have not migrated to authenticated browser access.
    #[graphql(guard = "FreshAdminGuard")]
    async fn update_network_access(
        &self,
        ctx: &Context<'_>,
        input: weaver_server_api_types::auth::types::NetworkAccessInput,
    ) -> Result<weaver_server_api_types::auth::types::NetworkAccessStatus> {
        use weaver_server_core::settings::persistence::{
            AuthenticatedNetworkAccessUpdate, NetworkBindAddressUpdate,
        };

        let security = ctx.data::<weaver_server_core::security::RuntimeSecurityConfig>()?;
        if !security.authenticated_access_mode() {
            return Err(weaver_server_api_core::auth::graphql_error(
                RefusalCode::LegacyNetworkAccess,
                "updateNetworkAccess requires authenticated browser access; use the legacy access-policy settings until migration is enabled",
            ));
        }
        let update_guard = security
            .network_policy_update_lock
            .clone()
            .lock_owned()
            .await;
        if !security.remembered_policy_valid() && input.trusted_proxies.is_none() {
            return Err(weaver_server_api_core::auth::graphql_error(
                RefusalCode::InvalidNetworkPolicy,
                "Review and submit both trusted networks and trusted proxies to repair the stored policy",
            ));
        }
        let bind_status = crate::auth::query::http_bind_address_status(ctx).await?;
        let request =
            ctx.data_opt::<weaver_server_api_types::auth::types::NetworkRequestSecurityContext>();
        // Validate both values before the transaction begins. A malformed bind
        // cannot leave a newly saved trusted-network list behind.
        let preview = weaver_server_api_types::auth::types::preview_network_access(
            &input,
            security,
            &bind_status,
            request,
        )?;
        let trusted_networks_json = (!security.trust_env_pinned)
            .then(|| weaver_json::to_string(&preview.trusted_networks))
            .transpose()
            .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
        let trusted_proxies_json = (!security.proxies_env_pinned()
            && input.trusted_proxies.is_some())
        .then(|| weaver_json::to_string(&preview.trusted_proxies))
        .transpose()
        .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
        let bind_address = if bind_status.editable {
            match input.bind_address.as_deref() {
                None => NetworkBindAddressUpdate::Unchanged,
                Some(value) if value.trim().is_empty() => NetworkBindAddressUpdate::Clear,
                Some(_) => NetworkBindAddressUpdate::Set(
                    preview
                        .bind_address
                        .clone()
                        .expect("validated non-empty bind address"),
                ),
            }
        } else {
            NetworkBindAddressUpdate::Unchanged
        };
        let parsed_networks = preview
            .trusted_networks
            .iter()
            .filter_map(|entry| weaver_server_core::security::parse_ip_or_cidr(entry))
            .collect();
        let parsed_proxies = preview
            .trusted_proxies
            .iter()
            .filter_map(|entry| weaver_server_core::security::parse_ip_or_cidr(entry))
            .collect();
        let db = ctx.data::<Database>()?.clone();
        let live_security = security.clone();
        spawn_blocking_with(
            move || {
                let _update_guard = update_guard;
                db.update_authenticated_network_access(&AuthenticatedNetworkAccessUpdate {
                    trusted_proxies_json,
                    trusted_networks_json,
                    bind_address,
                })?;
                // Keep commit and publication together even if the HTTP request is cancelled.
                live_security.set_authenticated_network_policy(parsed_networks, parsed_proxies);
                live_security.mark_security_configured();
                Ok::<_, weaver_server_core::StateError>(())
            },
            state_error,
        )
        .await?;

        // Publish after commit only. Failed writes leave every router clone
        // on the prior policy and make a retry safe.
        crate::auth::query::network_access_status(ctx).await
    }

    /// Change the browser-admission policy: mode plus trusted networks.
    /// Applies immediately — trust is live state, unlike the bind address.
    #[graphql(guard = "FreshAdminGuard")]
    async fn set_access_policy(
        &self,
        ctx: &Context<'_>,
        mode: weaver_server_api_types::auth::types::AccessModeGql,
        trusted_networks: Option<Vec<String>>,
    ) -> Result<bool> {
        use weaver_server_core::security::{
            AccessMode, LOCAL_NETWORK_PRESETS, LOOPBACK_NETWORKS, RuntimeSecurityConfig,
            SETTING_ACCESS_MODE, SETTING_TRUSTED_NETWORKS,
        };

        let security = ctx.data::<RuntimeSecurityConfig>()?;
        if security.authenticated_access_mode() {
            return Err(weaver_server_api_core::auth::graphql_error(
                RefusalCode::AuthenticatedNetworkAccess,
                "authenticated browser access does not support legacy access modes; use updateNetworkAccess to restrict remembered browser sessions",
            ));
        }
        if security.trust_env_pinned {
            return Err(graphql_error(
                RefusalCode::EnvPinned,
                "WEAVER_TRUSTED_CIDRS is set in this deployment's environment, which takes \
                 precedence; change it there instead",
            ));
        }
        let Some(parsed_mode) = mode.choice() else {
            return Err(invalid_input(
                "only WEAVER_TRUSTED_CIDRS in the environment sets this access mode",
            ));
        };
        if security.strict_security && !matches!(parsed_mode, AccessMode::LoginRequired) {
            return Err(graphql_error(
                RefusalCode::StrictSecurity,
                "WEAVER_STRICT_SECURITY=1 refuses trusting access modes",
            ));
        }
        // No-login means no credentials; switching to it while a login exists
        // would strand a stored password that silently stops mattering. Force
        // the explicit order: disable login first, then loosen the policy.
        let login_enabled = ctx
            .data::<weaver_server_core::auth::LoginAuthCache>()?
            .snapshot()
            .is_some();
        if matches!(parsed_mode, AccessMode::NoLogin) && login_enabled {
            return Err(graphql_error(
                RefusalCode::Conflict,
                "disable login before switching to no-login mode",
            ));
        }

        let networks: Vec<String> = match (parsed_mode, trusted_networks) {
            (AccessMode::LoginExceptLocal, Some(entries)) => {
                if entries.iter().all(|entry| entry.trim().is_empty()) {
                    return Err(invalid_input(
                        "trusted networks must not be empty for this access mode",
                    ));
                }
                entries
                    .iter()
                    .map(|entry| entry.trim().to_string())
                    .filter(|entry| !entry.is_empty())
                    .collect()
            }
            (AccessMode::LoginExceptLocal, None) => LOCAL_NETWORK_PRESETS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            (AccessMode::NoLogin, _) => LOOPBACK_NETWORKS.iter().map(|s| s.to_string()).collect(),
            (AccessMode::LoginRequired, _) => Vec::new(),
        };

        // Validate through the exact parser startup settles with — one JSON
        // round-trip, all-or-nothing, no second grammar to drift.
        let networks_json = weaver_json::to_string(&networks)
            .map_err(|e| graphql_error(RefusalCode::Internal, e.to_string()))?;
        let parsed_networks =
            weaver_server_core::security::parse_trusted_networks_json(&networks_json)
                .map_err(|error| invalid_input(error.to_string()))?;

        let db = ctx.data::<weaver_server_core::Database>()?.clone();
        let mode_value = parsed_mode.as_setting_value().to_string();
        let json_for_store = networks_json.clone();
        let store_networks = matches!(parsed_mode, AccessMode::LoginExceptLocal);
        spawn_blocking_with(
            move || {
                db.set_setting(SETTING_ACCESS_MODE, &mode_value)?;
                if store_networks {
                    db.set_setting(SETTING_TRUSTED_NETWORKS, &json_for_store)?;
                }
                Ok::<_, weaver_server_core::StateError>(())
            },
            state_error,
        )
        .await?;

        security.set_trusted_cidrs(parsed_networks);
        // The stored mode is now a decision, not a default: an operator who
        // picks no-login here must not have the first-run wizard served back to
        // every browser outside the machine on the next page load.
        security.mark_security_configured();
        info!(
            mode = parsed_mode.as_setting_value(),
            networks = ?networks,
            "access policy changed; effective immediately"
        );
        Ok(true)
    }

    /// Enable login protection with a username and password.
    #[graphql(guard = "FreshAdminGuard")]
    async fn enable_login(
        &self,
        ctx: &Context<'_>,
        username: String,
        password: String,
    ) -> Result<bool> {
        if ctx
            .data::<weaver_server_core::security::RuntimeSecurityConfig>()?
            .authenticated_access_mode()
        {
            return Err(graphql_error(
                RefusalCode::Conflict,
                "login is already required; use changePassword to change credentials",
            ));
        }
        if username.is_empty() || password.is_empty() {
            return Err(invalid_input("username and password must not be empty"));
        }
        weaver_server_core::auth::check_password_length(&password)
            .map_err(|error| invalid_input(error.to_string()))?;
        let permit = weaver_server_core::auth::service::password_work_permit()
            .map_err(|busy| graphql_error(RefusalCode::AuthBusy, busy.to_string()))?;
        // Hashing fails only inside Weaver: a salt or argon2 fault.
        let hash = spawn_blocking_with(
            move || {
                let _permit = permit;
                weaver_server_core::auth::hash_password(&password)
            },
            |error| graphql_error(RefusalCode::Internal, error.to_string()),
        )
        .await?;
        let db = ctx.data::<Database>()?.clone();
        let auth_cache = ctx
            .data::<weaver_server_core::auth::LoginAuthCache>()?
            .clone();
        // The new hash is a new signing key: nothing is stored for it.
        let signing_keys = SigningKeys::for_database(&db)
            .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
        let username_for_db = username.clone();
        let hash_for_db = hash.clone();
        spawn_blocking_with(
            move || db.set_auth_credentials(&username_for_db, &hash_for_db),
            state_error,
        )
        .await?;
        auth_cache.replace(Some(weaver_server_core::auth::CachedLoginAuth::new(
            username,
            hash,
            &signing_keys,
        )));
        info!("login protection enabled");
        Ok(true)
    }
    /// Disable login protection.
    #[graphql(guard = "FreshAdminGuard")]
    async fn disable_login(&self, ctx: &Context<'_>) -> Result<bool> {
        if ctx
            .data::<weaver_server_core::security::RuntimeSecurityConfig>()?
            .authenticated_access_mode()
        {
            return Err(graphql_error(
                RefusalCode::Conflict,
                "authenticated browser access cannot be downgraded by disabling login",
            ));
        }
        let db = ctx.data::<Database>()?.clone();
        let auth_cache = ctx
            .data::<weaver_server_core::auth::LoginAuthCache>()?
            .clone();
        spawn_blocking_with(move || db.clear_auth_credentials(), state_error).await?;
        auth_cache.clear();
        info!("login protection disabled");
        Ok(true)
    }
    /// Change the login password. Requires the current password for verification.
    #[graphql(guard = "FreshAdminGuard")]
    async fn change_password(
        &self,
        ctx: &Context<'_>,
        current_password: String,
        new_password: String,
    ) -> Result<bool> {
        weaver_server_core::auth::check_password_length(&new_password)
            .map_err(|error| invalid_input(error.to_string()))?;
        let db = ctx.data::<Database>()?.clone();
        let auth_cache = ctx
            .data::<weaver_server_core::auth::LoginAuthCache>()?
            .clone();
        let db2 = db.clone();
        let creds = auth_cache
            .snapshot()
            .ok_or_else(|| graphql_error(RefusalCode::LoginNotEnabled, "login is not enabled"))?;

        let hash = creds.password_hash.clone();
        let permit = weaver_server_core::auth::service::password_work_permit()
            .map_err(|busy| graphql_error(RefusalCode::AuthBusy, busy.to_string()))?;
        // A wrong current password is the caller's; a hash that failed is a
        // fault inside Weaver.
        let new_hash = spawn_blocking_with(
            move || {
                let _permit = permit;
                if !weaver_server_core::auth::verify_password(&current_password, &hash) {
                    return Err(graphql_error(
                        RefusalCode::InvalidPassword,
                        "current password is incorrect",
                    ));
                }
                weaver_server_core::auth::hash_password(&new_password)
                    .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))
            },
            |error| error,
        )
        .await?;
        // The new hash is a new signing key, so every token signed under the
        // old password stops verifying once the cache holds it.
        let signing_keys = SigningKeys::for_database(&db)
            .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
        let username = creds.username.clone();
        let new_hash_for_db = new_hash.clone();
        spawn_blocking_with(
            move || {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;
                db2.change_auth_credentials_and_revoke_sessions(&username, &new_hash_for_db, now)
            },
            state_error,
        )
        .await?;
        auth_cache.replace(Some(weaver_server_core::auth::CachedLoginAuth::new(
            creds.username,
            new_hash,
            &signing_keys,
        )));
        info!("login password changed");
        Ok(true)
    }

    /// Revoke every durable browser session after a recent password check.
    #[graphql(guard = "FreshAdminGuard")]
    async fn sign_out_all(&self, ctx: &Context<'_>) -> Result<bool> {
        let db = ctx.data::<Database>()?.clone();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        spawn_blocking_with(move || db.revoke_all_browser_sessions(now), state_error).await?;
        Ok(true)
    }

    /// Save the sign-in provider. An enabled provider, and one whose address,
    /// client or certificates changed, has to answer first; the refusal names
    /// the failing step in its `code` and `step`.
    #[graphql(guard = "FreshAdminGuard")]
    async fn save_oidc_provider(
        &self,
        ctx: &Context<'_>,
        input: OidcProviderInput,
    ) -> Result<OidcSettings> {
        oidc::save(ctx, input).await
    }

    /// Ask a sign-in provider for its discovery document and keys without
    /// saving anything.
    #[graphql(guard = "AdminGuard")]
    async fn test_oidc_provider(
        &self,
        ctx: &Context<'_>,
        input: OidcProviderInput,
    ) -> Result<OidcProviderTest> {
        oidc::test(ctx, input).await
    }

    /// Remove a linked app's access. Its tokens stop working at once. False
    /// when there was no such link.
    #[graphql(guard = "FreshAdminGuard")]
    async fn revoke_oauth_app(&self, ctx: &Context<'_>, grant_id: i64) -> Result<bool> {
        crate::auth::oauth::revoke(ctx, grant_id).await
    }

    /// Allow other devices to use the server the Android app runs, or refuse
    /// them. Refusing applies at once; the server listens for them, or stops,
    /// at the next start. Paired devices are kept either way.
    #[graphql(guard = "FreshAdminGuard")]
    async fn set_other_devices(
        &self,
        ctx: &Context<'_>,
        enabled: bool,
    ) -> Result<crate::auth::other_devices::OtherDevices> {
        crate::auth::other_devices::set(ctx, enabled).await
    }

    /// Remove a paired device. Its access ends at once. False when there was
    /// no such device.
    #[graphql(guard = "FreshAdminGuard")]
    async fn remove_paired_device(&self, ctx: &Context<'_>, id: i64) -> Result<bool> {
        crate::auth::other_devices::remove(ctx, id).await
    }

    /// Show a pairing code: the one that still works, or a new one. Only the
    /// app that runs Weaver may ask, and only while other devices are allowed.
    #[graphql(guard = "DeviceGuard")]
    async fn open_pairing(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::auth::other_devices::PairingState> {
        crate::auth::other_devices::open_pairing(ctx)
    }

    /// Discard the pairing code on show.
    #[graphql(guard = "DeviceGuard")]
    async fn close_pairing(&self, ctx: &Context<'_>) -> Result<bool> {
        crate::auth::other_devices::close_pairing(ctx)
    }

    /// Remove the sign-in provider and end every session it signed in. False
    /// when there was none.
    #[graphql(guard = "FreshAdminGuard")]
    async fn delete_oidc_provider(&self, ctx: &Context<'_>) -> Result<bool> {
        oidc::delete(ctx).await
    }

    /// The path, under the base URL, that signs this browser in with the
    /// provider and makes that account the only one that may sign in.
    #[graphql(guard = "FreshAdminGuard")]
    async fn start_oidc_subject_link(&self, ctx: &Context<'_>) -> Result<String> {
        oidc::start_subject_link(ctx).await
    }
    /// Make a one-time code secret that waits for `confirmOneTimeCodes`.
    /// Sign-in stays as it is until then, and a second start replaces the
    /// first.
    #[graphql(guard = "FreshAdminGuard")]
    async fn start_one_time_codes(&self, ctx: &Context<'_>) -> Result<OneTimeCodeEnrolment> {
        one_time_codes::start(ctx).await
    }

    /// Turn one-time codes on with a code of the started secret. Returns the
    /// recovery codes, which cannot be shown again.
    #[graphql(guard = "FreshAdminGuard")]
    async fn confirm_one_time_codes(&self, ctx: &Context<'_>, code: String) -> Result<Vec<String>> {
        one_time_codes::confirm(ctx, code).await
    }

    /// Replace every recovery code. Returns the new ones, which cannot be
    /// shown again.
    #[graphql(guard = "FreshAdminGuard")]
    async fn regenerate_recovery_codes(&self, ctx: &Context<'_>) -> Result<Vec<String>> {
        one_time_codes::regenerate_recovery_codes(ctx).await
    }

    /// Turn one-time codes off and delete the secret and the recovery codes.
    /// False when there was nothing to delete.
    #[graphql(guard = "FreshAdminGuard")]
    async fn turn_off_one_time_codes(&self, ctx: &Context<'_>) -> Result<bool> {
        one_time_codes::turn_off(ctx).await
    }

    /// Start adding a passkey for the host of the page that asks.
    #[graphql(guard = "FreshAdminGuard")]
    async fn start_passkey_registration(&self, ctx: &Context<'_>) -> Result<PasskeyRegistration> {
        passkeys::start_registration(ctx).await
    }

    /// Add the passkey the browser's authenticator made.
    #[graphql(guard = "FreshAdminGuard")]
    async fn finish_passkey_registration(
        &self,
        ctx: &Context<'_>,
        ceremony: String,
        #[graphql(desc = "The browser's public key credential, bytes in base64url.")]
        credential: graphql_turbo::Json<graphql_turbo::Value>,
        name: String,
    ) -> Result<Passkey> {
        passkeys::finish_registration(ctx, ceremony, credential.0, name).await
    }

    /// Give a passkey another name.
    #[graphql(guard = "FreshAdminGuard")]
    async fn rename_passkey(&self, ctx: &Context<'_>, id: i64, name: String) -> Result<Passkey> {
        passkeys::rename(ctx, id, name).await
    }

    /// Remove a passkey. Sessions it signed in go on. False when there was no
    /// such passkey.
    #[graphql(guard = "FreshAdminGuard")]
    async fn remove_passkey(&self, ctx: &Context<'_>, id: i64) -> Result<bool> {
        passkeys::remove(ctx, id).await
    }
}
