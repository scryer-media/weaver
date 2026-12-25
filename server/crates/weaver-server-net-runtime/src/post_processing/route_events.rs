// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Raises ROUTE_DOWN as a configured route goes down, and ROUTE_UP as one
// told down comes back. The routes' health tells of each one as it turns,
// from the interface check and from the hops' own dials, so an idle daemon
// does no work here beyond waking for a down held by the quiet period.

use std::sync::Arc;
use weaver_server_postproc::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;

use super::quota_events::QuotaEventDirs;
use weaver_server_net::proxies::route_health::follow_routes;
use weaver_server_net::proxies::route_health::{RouteChange, RouteEvent, RouteHealth};
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_postproc::post_processing::events::{About, EventContext};
use weaver_server_postproc::post_processing::facts::{EventFacts, RouteDownFacts, RouteUpFacts};
use weaver_server_postproc::post_processing::handlers::RaisedEvent;
use weaver_server_postproc::post_processing::model::{QueueEvent, ScriptEventLabel, vars};
use weaver_server_postproc::post_processing::runner::CompatibilityFacts;

/// Queue a ROUTE_DOWN or ROUTE_UP event for each route `health` tells of,
/// and tell the downs that waited out the quiet period when it ends. Ends
/// once `health` is dropped.
pub fn spawn_route_events<D: PostprocDatabase>(
    health: &Arc<RouteHealth>,
    db: D,
    dirs: QuotaEventDirs,
) -> tokio::task::JoinHandle<()> {
    follow_routes(health, move |event| {
        if db.queue_events_possible() {
            drop(db.admit_queue_script_event(
                RaisedEvent::new(route_event(event, &dirs), route_facts(event)),
                false,
            ));
        }
    })
}

fn route_facts(route: &RouteEvent) -> EventFacts {
    let facts = EventFacts::jobless();
    let route = route.clone();
    match route.change {
        RouteChange::Down => facts.route_down(RouteDownFacts {
            egress_id: route.egress_id,
            route_kind: route.kind,
            route_name: route.name,
            reason: route
                .reason
                .map(|reason| reason.to_string())
                .unwrap_or_default(),
        }),
        RouteChange::Up => facts.route_up(RouteUpFacts {
            egress_id: route.egress_id,
            route_kind: route.kind,
            route_name: route.name,
        }),
    }
}

// The event for `route`. It belongs to no job, and only a down has a reason.
pub fn route_event(route: &RouteEvent, dirs: &QuotaEventDirs) -> EventContext {
    let event = match route.change {
        RouteChange::Down => QueueEvent::RouteDown,
        RouteChange::Up => QueueEvent::RouteUp,
    };
    let reason = (route.change == RouteChange::Down).then(|| {
        let reason = route.reason.as_ref().map(ToString::to_string);
        (vars::ROUTE_REASON, reason.unwrap_or_default())
    });
    EventContext {
        about: About::Other,
        job_id: None,
        event: ScriptEventLabel::Queue(event),
        category: None,
        cwd: dirs.data.clone(),
        env: [
            ("NZBNA_EVENT", event.as_str().to_string()),
            (vars::EGRESS_ID, route.egress_id.to_string()),
            (vars::ROUTE_KIND, route.kind.as_str().to_string()),
            (vars::ROUTE_NAME, route.name.clone()),
        ]
        .into_iter()
        .chain(reason)
        .map(|(name, value)| (name.to_string(), value))
        .collect(),
        facts: CompatibilityFacts {
            data_dir: Some(dirs.data.clone()),
            intermediate_dir: Some(dirs.intermediate.clone()),
            complete_dir: Some(dirs.complete.clone()),
            ..Default::default()
        },
        instances: None,
        scratch: None,
    }
}
