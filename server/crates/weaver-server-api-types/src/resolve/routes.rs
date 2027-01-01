// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::networking::LegState;
use crate::proxies::{RoutingFailure, RoutingPolicyGql, RoutingState, RoutingStatus};
use graphql_turbo::{Context, Result};
use std::time::Duration;
use weaver_server_api_core::observability::{refusal_error, spawn_blocking_db};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_core::proxies::{Consumer, ProxiesPersistenceQueries};
use weaver_server_core::{Database, SchedulerHandle, proxies};

pub async fn policy_for(ctx: &Context<'_>, consumer: Consumer) -> Result<RoutingPolicyGql> {
    let db = ctx.data::<Database>()?.clone();
    Ok(
        spawn_blocking_db("proxies.routing", move || db.proxy_routing_policy(consumer))
            .await?
            .into(),
    )
}

pub fn status_for(ctx: &Context<'_>, consumer: Consumer) -> Result<RoutingStatus> {
    let legs = ctx
        .data::<SchedulerHandle>()?
        .proxy_runtime()
        .map_or_default(|runtime| {
            crate::resolve::network::flow(&runtime)
                .legs
                .into_iter()
                .filter(|leg| leg.consumer == consumer.key())
                .collect::<Vec<_>>()
        });
    let status = match ctx.data::<SchedulerHandle>()?.proxy_runtime() {
        Some(runtime) => runtime
            .route(consumer, Duration::from_secs(30))
            .map_err(route_error)?
            .status(),
        None => proxies::RoutingStatus::default(),
    };
    let active = legs.iter().find(|leg| leg.state == LegState::Up);
    let selected_proxy_id = active.map_or(status.selected_proxy_id, |leg| leg.selected_proxy_id);
    let state = if let Some(leg) = active {
        if leg.selected_proxy_id.is_some() {
            RoutingState::Proxy
        } else {
            RoutingState::Direct
        }
    } else if !legs.is_empty()
        && legs
            .iter()
            .all(|leg| matches!(leg.state, LegState::Down | LegState::Blocked))
    {
        RoutingState::Blocked
    } else {
        match status.state {
            proxies::RouteState::Idle => RoutingState::Idle,
            proxies::RouteState::Proxy => RoutingState::Proxy,
            proxies::RouteState::Direct => RoutingState::Direct,
            proxies::RouteState::Blocked => RoutingState::Blocked,
        }
    };
    Ok(RoutingStatus {
        legs,
        state,
        selected_proxy_id,
        failures: status
            .failures
            .into_iter()
            .map(|(proxy_id, fault)| RoutingFailure::new(proxy_id, &fault))
            .collect(),
    })
}

// Server `id`'s saved posting route, `None` when it has none.
async fn saved_posting_policy(
    ctx: &Context<'_>,
    id: u32,
) -> Result<Option<proxies::RoutingPolicy>> {
    let db = ctx.data::<Database>()?.clone();
    spawn_blocking_db("network.posting_route", move || {
        db.saved_routing_policy(Consumer::Post(id))
    })
    .await
}

pub async fn posting_route_for(
    ctx: &Context<'_>,
    id: u32,
) -> Result<Option<crate::networking::RouteGql>> {
    Ok(saved_posting_policy(ctx, id).await?.map(Into::into))
}

pub async fn posting_policy_for(ctx: &Context<'_>, id: u32) -> Result<Option<RoutingPolicyGql>> {
    Ok(saved_posting_policy(ctx, id).await?.map(Into::into))
}

// The posting route's state, once the routes in force hold it; `None` while
// the server posts on its download route.
pub fn posting_status_for(ctx: &Context<'_>, id: u32) -> Result<Option<RoutingStatus>> {
    let consumer = Consumer::Post(id);
    let routed = ctx
        .data::<SchedulerHandle>()?
        .proxy_runtime()
        .is_some_and(|runtime| runtime.routes_consumer(consumer));
    if !routed {
        return Ok(None);
    }
    status_for(ctx, consumer).map(Some)
}

// A route that could not be built, worded as it stands, under the code of
// its kind.
pub fn route_error(error: proxies::RouteError) -> graphql_turbo::Error {
    use proxies::RouteError;
    let message = error.to_string();
    match error {
        RouteError::Refused(refusal) => refusal_error(refusal),
        RouteError::Missing(_) | RouteError::ConsumerGone => {
            weaver_server_api_core::auth::graphql_error(RefusalCode::NotFound, message)
        }
        RouteError::Invalid(_) | RouteError::NoFetches(_) => {
            weaver_server_api_core::auth::graphql_error(RefusalCode::InvalidInput, message)
        }
        RouteError::Changing
        | RouteError::Stopped
        | RouteError::Full
        | RouteError::Allocation(_)
        | RouteError::MemberUnusable { .. }
        | RouteError::LegDown(_) => {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Conflict, message)
        }
        RouteError::Fault(_) => {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, message)
        }
    }
}

#[cfg(test)]
mod route_error_tests {
    use super::*;
    use proxies::RouteError;

    // Each kind of route failure answers with its code and its sentence.
    #[test]
    fn each_route_failure_carries_the_code_of_its_kind() {
        let refusal = proxies::NetworkRefusal::PoolGone;
        let refused = route_error(RouteError::Refused(refusal.clone()));
        let direct = refusal_error(refusal);
        assert_eq!(refused.message, direct.message);
        assert_eq!(refused.extensions(), direct.extensions());
        let cases = [
            (
                RouteError::Missing(proxies::MissingPart::Proxy),
                "NOT_FOUND",
            ),
            (RouteError::ConsumerGone, "NOT_FOUND"),
            (
                RouteError::Invalid(proxies::HopInvalid::Http3NotFirst),
                "INVALID_INPUT",
            ),
            (RouteError::Changing, "CONFLICT"),
            (RouteError::Stopped, "CONFLICT"),
            (RouteError::Full, "CONFLICT"),
            (RouteError::MemberUnusable { proxy: 4, pool: 2 }, "CONFLICT"),
            (
                RouteError::LegDown(proxies::LegDown::QuotaReached),
                "CONFLICT",
            ),
            (
                RouteError::NoFetches(proxies::FetchlessRoute::Share),
                "INVALID_INPUT",
            ),
            (
                RouteError::Fault(proxies::RouteFault::Bridge(
                    proxies::BridgeFault::Credentials,
                )),
                "INTERNAL",
            ),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            let refused = route_error(error);
            assert_eq!(refused.message, message);
            assert_eq!(
                refused.extensions().get("code"),
                Some(&graphql_turbo::Value::from(code))
            );
        }
    }
}
