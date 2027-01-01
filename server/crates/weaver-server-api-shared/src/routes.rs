// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{sync::Arc, time::Duration};

use graphql_turbo::{Context, Result};
use weaver_server_core::{
    SchedulerHandle,
    proxies::{self, Consumer, NetworkRefusal, ProxyRuntime, RoutingPolicy},
};

use weaver_server_api_core::observability::refusal_error;
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::networking::RouteInput;

pub use weaver_server_api_types::resolve::routes::route_error;

pub fn runtime(ctx: &Context<'_>) -> Result<Arc<ProxyRuntime>> {
    ctx.data::<SchedulerHandle>()?
        .proxy_runtime()
        .ok_or_else(|| {
            weaver_server_api_core::auth::graphql_error(
                RefusalCode::Internal,
                "proxy runtime unavailable",
            )
        })
}

pub fn draft_route(
    ctx: &Context<'_>,
    consumer: Consumer,
    input: Option<RoutingPolicy>,
) -> Result<Arc<proxies::DraftNetworkRoute>> {
    let runtime = runtime(ctx)?;
    let policy = input.unwrap_or_else(|| runtime.policy(consumer));
    // A route the operator may not save is refused by its code; a draft that
    // cannot be built for any other reason answers the code of its kind.
    runtime
        .network
        .validate_policy(&policy)
        .map_err(refusal_error)?;
    runtime
        .network
        .draft_route(consumer, policy, Duration::from_secs(30))
        .map_err(route_error)
}

pub fn selected_policy(
    routing: Option<weaver_server_api_types::proxies::RoutingPolicyInput>,
    route: Option<RouteInput>,
) -> Result<Option<proxies::RoutingPolicy>> {
    match (routing, route) {
        (Some(_), Some(_)) => Err(refusal_error(NetworkRefusal::RouteAndRoutingBoth)),
        (Some(legacy), None) => Ok(Some(legacy.into())),
        (None, Some(input)) => {
            let dns_profile_id = input.dns_profile_id;
            let route = input.route()?;
            Ok(Some(proxies::RoutingPolicy {
                legs: route.legs,
                failover: route.failover,
                dns_profile_id,
                ..Default::default()
            }))
        }
        (None, None) => Ok(None),
    }
}

pub fn refresh<'a>(
    ctx: &'a Context<'_>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move { reload_routes(ctx.data::<SchedulerHandle>()?).await })
}

// Reload the routes from what is saved, when the server runs them.
pub async fn reload_routes(handle: &SchedulerHandle) -> Result<()> {
    if let Some(runtime) = handle.proxy_runtime() {
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
    }
    Ok(())
}
