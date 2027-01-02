// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::networking::{
    EgressBindingKind, EgressHealthWord, EgressInterfaceGql, LegState, NetworkConsumerFlow,
    NetworkConsumerKind, NetworkFailingHop, NetworkFlow, NetworkLegFlow, NetworkPoolFlow,
    NetworkPoolMemberFlow, PoolMemberState, RouteLegGql, RungKind, RungStateWord,
};
use weaver_server_core::proxies as core;
use weaver_server_core::proxies::ProxyRuntime;

pub fn egress_gql(
    e: core::EgressInterface,
    interfaces: &core::InterfaceSnapshot,
    network: &core::NetworkRuntime,
) -> EgressInterfaceGql {
    let usage = network.egress_quota_usage(e.id);
    let (health, reason) = match interfaces.health(&e, None) {
        core::EgressHealth::Down(reason) => (EgressHealthWord::Down, Some(reason.to_string())),
        _ if usage.as_ref().is_some_and(|usage| usage.blocked) => (
            EgressHealthWord::Down,
            Some(core::LegDown::QuotaReached.to_string()),
        ),
        core::EgressHealth::Up => (EgressHealthWord::Up, None),
        core::EgressHealth::Unknown => (
            EgressHealthWord::Unknown,
            interfaces.error.as_ref().map(ToString::to_string),
        ),
    };
    let quota_usage = network.egress_usage(e.id).map(Into::into);
    let addresses = interfaces
        .interfaces
        .iter()
        .filter(|interface| interface.up)
        .flat_map(|interface| {
            interface.addresses.iter().filter(|address| {
                // Loopback can never be the source of an outbound connection.
                address.usable()
                    && !address.address.is_loopback()
                    && match &e.binding {
                        core::EgressBinding::System => true,
                        core::EgressBinding::Interface { name } => name == &interface.name,
                        core::EgressBinding::SourceAddress { address: source } => {
                            source == &address.address
                        }
                    }
            })
        })
        .map(|address| address.address.to_string())
        .collect();
    let (binding_kind, interface_name, source_address) = match e.binding {
        core::EgressBinding::System => (EgressBindingKind::System, None, None),
        core::EgressBinding::Interface { name } => (EgressBindingKind::Interface, Some(name), None),
        core::EgressBinding::SourceAddress { address } => (
            EgressBindingKind::SourceAddress,
            None,
            Some(address.to_string()),
        ),
    };
    EgressInterfaceGql {
        id: e.id,
        name: e.name,
        binding_kind,
        interface_name,
        source_address,
        addresses,
        enabled: e.enabled,
        download_bps: e.download_bps,
        upload_bps: e.upload_bps,
        quota: e.quota.into(),
        quota_usage,
        health,
        reason,
    }
}

// A leg that is up with nothing open or opening is idle, unless every rung
// of its path fails at a hop: it then has nothing it can carry, and is down
// for its first failing hop. Short of that, a leg a torrent session is
// being built on is opening, as that session's route and torrents read.
fn settle_unused(leg: &mut NetworkLegFlow, sessions_opening: u64) {
    if leg.state != LegState::Up || leg.open != 0 || leg.opening != 0 {
        return;
    }
    let failing = (!leg.rung_states.is_empty() && leg.failing_hops.len() == leg.rung_states.len())
        .then(|| leg.failing_hops.first())
        .flatten();
    match failing {
        Some(hop) => {
            leg.reason = Some(format!("proxy {}: {}", hop.proxy_id, hop.reason));
            leg.state = LegState::Down;
        }
        None if sessions_opening > 0 => leg.state = LegState::Opening,
        None => leg.state = LegState::Idle,
    }
}

// Attach the shared router's status only to a leg using it. A mixed
// ladder or pool with no selected exit may still use an external router.
pub fn router_health(
    leg: &mut NetworkLegFlow,
    proxies: &std::collections::HashSet<u32>,
    pools: &std::collections::HashSet<u32>,
    state: weaver_i2p_router::driver::State,
    outbound_only: bool,
) {
    use weaver_i2p_router::driver::{Reason, State};
    let built_in = match leg.selected_proxy_id {
        Some(id) => proxies.contains(&id),
        None => {
            !leg.path.direct_fallback
                && !leg.path.rungs.is_empty()
                && leg.path.rungs.iter().all(|rung| match rung.kind {
                    RungKind::Proxy => rung.proxy_id.is_some_and(|id| proxies.contains(&id)),
                    RungKind::Pool => rung.pool_id.is_some_and(|id| pools.contains(&id)),
                    RungKind::Chain => rung.chain_ids.last().is_some_and(|id| proxies.contains(id)),
                })
        }
    };
    if !built_in {
        return;
    }
    let (status, note) = match state {
        State::Off => (LegState::Blocked, "off"),
        State::Idle => (LegState::Idle, "idle"),
        State::Bootstrapping => (LegState::Opening, "bootstrapping"),
        State::Connecting => (LegState::Opening, "connecting"),
        State::Building => (LegState::Opening, "building tunnels"),
        State::Ready => (LegState::Up, "ready"),
        State::Degraded => (LegState::Up, "degraded"),
        State::RouteDown => (LegState::Down, "route down"),
        State::Stopping => (LegState::Blocked, "stopping"),
        State::Blocked(reason) => (
            LegState::Blocked,
            match reason {
                Reason::NeedsSources => "needs a bootstrap source",
                Reason::NeedsDns => "needs a DNS profile for its bootstrap sources",
                Reason::InvalidSources => "invalid bootstrap sources",
                Reason::BootstrapFailed => "bootstrap failed",
                Reason::UnreadableIdentity => "unreadable identity",
                Reason::RandomUnavailable => "random source unavailable",
                Reason::NoTransport => "no usable transport",
                Reason::Storage => "storage unavailable",
                Reason::LocalRecord => "own record cannot be built",
            },
        ),
    };
    if !matches!(leg.state, LegState::Down | LegState::Blocked) && status != LegState::Up {
        leg.state = status;
    }
    let reachability = if outbound_only {
        " (outbound only)"
    } else {
        ""
    };
    let mut report = format!("I2P router {note}{reachability}");
    if let Some(existing) = leg.reason.take() {
        report.push_str(" · ");
        report.push_str(&existing);
    }
    leg.reason = Some(report);
}

// One pool on one egress as its plan and members report it. Members keep
// their id order; `rank` carries where the plan dials each one.
pub fn pool_flow(
    pool_id: u32,
    egress_id: u32,
    plan: weaver_nntp::candidate_plan::PlanSnapshot<u32>,
    members: Vec<core::PoolMemberStatus>,
) -> NetworkPoolFlow {
    NetworkPoolFlow {
        pool_id,
        egress_id,
        pinned_member: plan.pinned,
        members: members
            .into_iter()
            .map(|m| {
                let evidence = plan.candidates.iter().find(|c| c.candidate == m.id);
                NetworkPoolMemberFlow {
                    id: m.id,
                    state: if m.blocked.is_some() {
                        PoolMemberState::Blocked
                    } else if m.opening > 0 {
                        PoolMemberState::Probing
                    } else {
                        evidence.map_or(PoolMemberState::Unmeasured, |candidate| {
                            candidate.state.into()
                        })
                    },
                    open: m.open,
                    opening: m.opening,
                    warmed: m.warmed,
                    blocked: m.blocked.as_ref().map(ToString::to_string),
                    handshake_ms: m.session_handshake.map(|d| d.as_secs_f64() * 1000.0),
                    connect_ms: evidence
                        .and_then(|c| c.connect_time)
                        .map(|d| d.as_secs_f64() * 1000.0),
                    rank: plan
                        .dial_order
                        .iter()
                        .position(|&candidate| candidate == m.id)
                        .map(|rank| rank as u32),
                    bytes_per_second: evidence.and_then(|c| c.bytes_per_second),
                    samples: evidence.map_or(0, |c| c.samples),
                    failures: evidence.map_or(0, |c| c.failures),
                    live_bytes_per_second: m.bytes_per_second,
                }
            })
            .collect(),
    }
}

pub fn flow(runtime: &ProxyRuntime) -> NetworkFlow {
    let mut legs = Vec::new();
    for route in runtime.network.live_routes() {
        // A leg whose path cannot be used, a proxy or pool on it gone or
        // disabled, is down for that reason, as its route reads. Read off
        // the legs' lock: a reload takes the configuration before the legs.
        let paths: Vec<_> = route
            .legs
            .read()
            .expect("route legs")
            .iter()
            .map(|leg| leg.definition.path.clone())
            .collect();
        let unusable: Vec<_> = paths
            .iter()
            .map(|path| {
                runtime
                    .network
                    .path_unusable(path)
                    .map(|down| down.to_string())
            })
            .collect();
        let definitions = route.legs.read().expect("route legs");
        for allocation in route.weighted.allocations() {
            let Some(leg) = definitions.get(allocation.position) else {
                continue;
            };
            let rung_states: Vec<RungStateWord> =
                leg.rung_states().into_iter().map(Into::into).collect();
            // A leg counts two failed dials before it cools, but its ladder
            // cools each rung on the first. With no connection open and every
            // rung cooling the leg has no path it may dial until one lapses,
            // so it is down even while its own failure count reads healthy.
            let ladder_cooling = allocation.open == 0
                && allocation.opening == 0
                && !rung_states.is_empty()
                && rung_states
                    .iter()
                    .all(|state| *state == RungStateWord::Cooldown);
            let unusable = unusable
                .get(allocation.position)
                .cloned()
                .flatten()
                .filter(|_| paths.get(allocation.position) == Some(&leg.definition.path));
            let (state, reason) = match allocation.health {
                core::LegHealthState::Up if unusable.is_some() => (LegState::Down, unusable),
                core::LegHealthState::Up if ladder_cooling => (
                    LegState::Down,
                    Some("every rung is cooling down".to_owned()),
                ),
                core::LegHealthState::Up => (LegState::Up, None),
                core::LegHealthState::Probing => (LegState::Probing, None),
                core::LegHealthState::Down(reason) => (LegState::Down, Some(reason.to_string())),
                core::LegHealthState::Blocked(reason) => {
                    (LegState::Blocked, Some(reason.to_string()))
                }
            };
            legs.push(NetworkLegFlow {
                consumer: route.consumer.key(),
                owner: route.consumer,
                position: allocation.position as i32,
                egress_id: leg.definition.egress_id,
                weight: leg.definition.weight,
                target: allocation.target,
                open: allocation.open,
                opening: allocation.opening,
                state,
                reason: reason.or_else(|| leg.warning.as_ref().map(ToString::to_string)),
                path: RouteLegGql::from(leg.definition.clone()).path,
                pinned_address: leg
                    .address_plan
                    .as_ref()
                    .and_then(|p| p.snapshot().pinned)
                    .map(|p| p.to_string()),
                source_address: allocation.source.map(|source| source.to_string()),
                public_address: None,
                bytes_per_second: allocation.bytes_per_second,
                selected_rung: allocation.path.as_ref().and_then(|path| path.rung),
                selected_proxy_id: allocation
                    .path
                    .as_ref()
                    .and_then(|path| path.proxies.last().copied()),
                rung_states,
                failing_hops: leg
                    .failing_hops()
                    .into_iter()
                    .enumerate()
                    .filter_map(|(rung, hop)| {
                        hop.map(|hop| NetworkFailingHop {
                            rung,
                            proxy_id: hop.proxy,
                            reason: hop.fault.to_string(),
                            code: hop.fault.code().into(),
                            params: graphql_turbo::Json(core::fault_params(&hop.fault)),
                        })
                    })
                    .collect(),
            });
        }
    }
    // Routes configured for consumers that have not dialed yet, such as an
    // inactive server, are part of the picture too: the operator configured
    // them, and an egress they depend on may already be missing.
    for leg in runtime.network.dormant_legs() {
        let unusable = runtime
            .network
            .path_unusable(&leg.definition.path)
            .map(|down| down.to_string());
        let (state, reason) = match leg.health {
            core::LegHealthState::Up | core::LegHealthState::Probing if unusable.is_some() => {
                (LegState::Down, unusable)
            }
            core::LegHealthState::Up | core::LegHealthState::Probing => (LegState::Up, None),
            core::LegHealthState::Down(reason) => (LegState::Down, Some(reason.to_string())),
            core::LegHealthState::Blocked(reason) => (LegState::Blocked, Some(reason.to_string())),
        };
        legs.push(NetworkLegFlow {
            consumer: leg.consumer.key(),
            owner: leg.consumer,
            position: leg.position as i32,
            egress_id: leg.definition.egress_id,
            weight: leg.definition.weight,
            target: 0,
            open: 0,
            opening: 0,
            state,
            reason,
            path: RouteLegGql::from(leg.definition).path,
            pinned_address: None,
            source_address: None,
            public_address: None,
            bytes_per_second: 0,
            selected_rung: None,
            selected_proxy_id: None,
            rung_states: Vec::new(),
            failing_hops: Vec::new(),
        });
    }
    // A leg torrent sessions run on carries what they hold on it, whether
    // they dial through its route or on sockets of their own. A leg that is
    // up with nothing open or opening is idle, or opening while a session
    // is being built on it.
    let sessions = runtime.network.torrent_traffic();
    for leg in &mut legs {
        let mut sessions_opening = 0;
        if let Some(traffic) = sessions.get(&(leg.owner, leg.position as usize)) {
            let (open, opening) = traffic.connections(u64::from(leg.open), u64::from(leg.opening));
            leg.open = u16::try_from(open).unwrap_or(u16::MAX);
            leg.opening = u16::try_from(opening).unwrap_or(u16::MAX);
            leg.bytes_per_second += traffic.bytes_per_second;
            sessions_opening = traffic.sessions_opening;
            leg.public_address = traffic.public_address.map(|address| address.to_string());
        }
        settle_unused(leg, sessions_opening);
    }
    let mut pools: Vec<_> = runtime
        .network
        .pool_status()
        .into_iter()
        .map(|(pool_id, egress_id, plan, members)| pool_flow(pool_id, egress_id, plan, members))
        .collect();
    pools.sort_by_key(|p| (p.pool_id, p.egress_id));
    legs.sort_by_cached_key(|leg| (leg.consumer.clone(), leg.position));
    let (mut egresses, mut profiles, mut definitions) = runtime.network.configuration_snapshot();
    let built_in: std::collections::HashSet<_> = profiles
        .iter()
        .filter(|p| p.enabled && p.i2p_mode == core::I2pMode::BuiltIn)
        .map(|p| p.id)
        .collect();
    if !built_in.is_empty() {
        let shared = definitions
            .iter()
            .filter(|pool| {
                pool.enabled
                    && !pool.member_ids.is_empty()
                    && pool.member_ids.iter().all(|id| built_in.contains(id))
            })
            .map(|pool| pool.id)
            .collect();
        let (state, snapshot) = runtime.network.i2p_diagnostics();
        let outbound_only = snapshot.is_some_and(|details| details.outbound_only);
        for leg in &mut legs {
            router_health(leg, &built_in, &shared, state, outbound_only);
        }
    }
    egresses.sort_by_key(|e| e.id);
    profiles.sort_by_key(|p| p.id);
    definitions.sort_by_key(|p| p.id);
    for pool in &mut pools {
        if let Some(definition) = definitions.iter().find(|p| p.id == pool.pool_id) {
            for id in &definition.member_ids {
                if !pool.members.iter().any(|member| member.id == *id) {
                    pool.members.push(NetworkPoolMemberFlow {
                        id: *id,
                        state: if profiles.iter().any(|p| p.id == *id && p.enabled) {
                            PoolMemberState::Unmeasured
                        } else {
                            PoolMemberState::Disabled
                        },
                        open: 0,
                        opening: 0,
                        warmed: false,
                        blocked: None,
                        handshake_ms: None,
                        connect_ms: None,
                        rank: None,
                        bytes_per_second: None,
                        samples: 0,
                        failures: 0,
                        live_bytes_per_second: 0,
                    });
                }
            }
            pool.members.sort_by_key(|member| member.id);
        }
    }
    let interfaces = runtime.network.interfaces();
    let mut consumers: Vec<_> = runtime
        .network
        .consumer_snapshot()
        .into_iter()
        .map(|(consumer, name, cap, route)| {
            let (kind, id) = NetworkConsumerKind::of(consumer);
            NetworkConsumerFlow {
                key: consumer.key(),
                id,
                name,
                kind,
                cap,
                route: route.into(),
            }
        })
        .collect();
    consumers.sort_by(|a, b| a.key.cmp(&b.key));
    NetworkFlow {
        consumers,
        legs,
        pools,
        egresses: egresses
            .into_iter()
            .map(|e| egress_gql(e, &interfaces, &runtime.network))
            .collect(),
        proxies: profiles.into_iter().map(Into::into).collect(),
        proxy_pools: definitions.into_iter().map(Into::into).collect(),
        sampled_at: jiff::Timestamp::now().as_millisecond() as f64 / 1000.0,
    }
}

#[cfg(test)]
mod tests;
