// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::proxies::{
    Consumer, DEFAULT_I2P_SAM_PORT, EgressBinding, I2pMode, I2pTunnels, NetworkRefusal,
    TorrentRouteFault, TorrentScope,
};

fn route(weights: &[u8], failover: Failover) -> Route {
    Route {
        legs: weights
            .iter()
            .map(|&weight| RouteLeg {
                egress_id: 0,
                weight,
                path: LegPath::Direct,
            })
            .collect(),
        failover,
    }
}

fn profile(id: u32, kind: ProxyKind) -> ProxyProfile {
    ProxyProfile {
        dns_profile_id: 0,
        id,
        name: format!("proxy-{id}"),
        kind,
        enabled: true,
        host: "proxy.example".into(),
        port: 443,
        dns_servers: match kind {
            ProxyKind::WireGuard => vec!["192.0.2.53".parse().unwrap()],
            _ => vec![],
        },
        tunnel_addresses: vec![],
        peer_public_key: None,
        mtu: 1420,
        keepalive_seconds: None,
        timeout_seconds: 30,
        host_key_fingerprint: None,
        natpmp: false,
        forwarded_port: None,
        i2p: None,
        i2p_mode: Default::default(),
        revision: 1,
        registered_dns_servers: None,
        secrets: Default::default(),
    }
}

// A tunnel saved with no keepalive sends the default one, whoever saved
// it; 0 switches it off, and any other value is sent as saved.
#[test]
fn a_tunnel_saved_with_no_keepalive_uses_the_default() {
    let mut wireguard = profile(1, ProxyKind::WireGuard);
    assert_eq!(
        wireguard.keepalive(),
        Some(weaver_tunnel::DEFAULT_WIREGUARD_KEEPALIVE)
    );
    wireguard.keepalive_seconds = Some(0);
    assert_eq!(wireguard.keepalive(), None);
    wireguard.keepalive_seconds = Some(40);
    assert_eq!(wireguard.keepalive(), Some(40));
}

// A WireGuard proxy's provider forwards a port by NAT-PMP from the gateway
// at host 1 of its first IPv4 tunnel network, or always the same port; any
// other proxy, and NAT-PMP with no IPv4 tunnel address, forwards none.
#[test]
fn a_wireguard_proxy_forwards_by_nat_pmp_or_a_fixed_port() {
    use weaver_tunnel::pipe::PortForwarding;
    let mut wireguard = profile(1, ProxyKind::WireGuard);
    wireguard.tunnel_addresses = vec!["fd00::2/128".into(), "10.2.0.2/32".into()];
    assert_eq!(wireguard.port_forwarding(), PortForwarding::None);

    wireguard.forwarded_port = Some(51413);
    assert_eq!(wireguard.port_forwarding(), PortForwarding::Fixed(51413));
    wireguard.forwarded_port = Some(0);
    assert_eq!(wireguard.port_forwarding(), PortForwarding::None);

    wireguard.natpmp = true;
    assert_eq!(
        wireguard.port_forwarding(),
        PortForwarding::NatPmp {
            gateway: "10.2.0.1".parse().unwrap()
        }
    );
    wireguard.tunnel_addresses = vec!["fd00::2/128".into()];
    assert_eq!(wireguard.port_forwarding(), PortForwarding::None);

    let mut socks = profile(2, ProxyKind::Socks5);
    socks.natpmp = true;
    socks.forwarded_port = Some(51413);
    assert_eq!(socks.port_forwarding(), PortForwarding::None);
}

#[test]
fn worked_example_and_hold_keep_the_cap() {
    let mut route = route(&[60, 30, 10], Failover::Redistribute);
    assert_eq!(
        route.targets(50, &[true, true, false]).unwrap(),
        [33, 17, 0]
    );
    route.failover = Failover::Hold;
    assert_eq!(
        route.targets(50, &[true, true, false]).unwrap(),
        [30, 15, 0]
    );
    assert_eq!(
        route.targets(50, &[false, false, false]).unwrap(),
        [0, 0, 0]
    );
    route.failover = Failover::Redistribute;
    assert_eq!(
        route.targets(50, &[false, false, false]).unwrap(),
        [0, 0, 0]
    );
}

#[test]
fn largest_remainder_properties_across_weights_caps_and_health() {
    for first in 1..99 {
        for second in 1..100 - first {
            let mut route = route(
                &[first, second, 100 - first - second],
                Failover::Redistribute,
            );
            for cap in [0, 1, 2, 3, 7, 20, 50, 100, u16::MAX] {
                let baseline = route.targets(cap, &[true; 3]).unwrap();
                for mask in 0..8 {
                    let healthy = [mask & 1 != 0, mask & 2 != 0, mask & 4 != 0];
                    route.failover = Failover::Redistribute;
                    let targets = route.targets(cap, &healthy).unwrap();
                    assert_eq!(
                        targets.iter().map(|&n| u32::from(n)).sum::<u32>(),
                        if mask == 0 { 0 } else { u32::from(cap) }
                    );
                    let denominator: u32 = route
                        .legs
                        .iter()
                        .zip(healthy)
                        .filter(|(_, up)| *up)
                        .map(|(leg, _)| u32::from(leg.weight))
                        .sum();
                    for (i, &target) in targets.iter().enumerate() {
                        if !healthy[i] {
                            assert_eq!(target, 0);
                        } else {
                            assert!(
                                u32::from(target)
                                    <= (u32::from(cap) * u32::from(route.legs[i].weight))
                                        .div_ceil(denominator)
                            );
                        }
                    }
                    route.failover = Failover::Hold;
                    let targets = route.targets(cap, &healthy).unwrap();
                    for i in 0..3 {
                        assert_eq!(targets[i], if healthy[i] { baseline[i] } else { 0 });
                    }
                }
            }
        }
    }
}

#[test]
fn ties_are_by_position_and_single_leg_matches_existing_capacity() {
    assert_eq!(
        route(&[50, 50], Failover::Redistribute)
            .targets(1, &[true, true])
            .unwrap(),
        [1, 0]
    );
    assert_eq!(
        route(&[50, 50], Failover::Hold)
            .targets(1, &[false, true])
            .unwrap(),
        [0, 0]
    );
    for mode in [Failover::Redistribute, Failover::Hold] {
        for cap in [0, 1, 50, u16::MAX] {
            assert_eq!(route(&[100], mode).targets(cap, &[true]).unwrap(), [cap]);
        }
    }
}

#[test]
fn malformed_weights_and_ladders_are_not_normalized() {
    for weights in [&[][..], &[0, 100], &[50, 49], &[101], &[1; 9]] {
        assert!(
            route(weights, Failover::Redistribute)
                .validate_shape()
                .is_err()
        );
    }
    let mut route = route(&[100], Failover::Redistribute);
    assert!(route.targets(50, &[]).is_err());
    route.legs[0].path = LegPath::Ladder {
        rungs: vec![],
        direct_fallback: true,
    };
    assert_eq!(
        route.validate_shape().unwrap_err(),
        NetworkRefusal::RouteLadderRungCount
    );
    route.legs[0].path = LegPath::Ladder {
        rungs: vec![Rung::Chain { ids: vec![1] }],
        direct_fallback: false,
    };
    assert_eq!(
        route.validate_shape().unwrap_err(),
        NetworkRefusal::RouteChainLength
    );
}

#[test]
fn legacy_proxy_only_and_blocked_routes_never_gain_direct_fallback() {
    for proxy_ids in [vec![], vec![1, 2]] {
        for allow_direct in [false, true] {
            let legacy = RoutingPolicy {
                proxy_ids: proxy_ids.clone(),
                allow_direct,
                ..Default::default()
            };
            let route = Route::from_legacy(&legacy);
            assert_eq!(route.legacy_policy(), Some(legacy));
            let encoded = weaver_json::to_string(&route).unwrap();
            assert_eq!(weaver_json::from_str::<Route>(&encoded).unwrap(), route);
        }
    }
}

#[test]
fn legacy_writes_refuse_lossy_routes() {
    let mut route = route(&[100], Failover::Redistribute);
    route.legs[0].egress_id = 1;
    assert!(route.legacy_policy().is_none());
    route.legs[0].egress_id = 0;
    for rung in [Rung::Pool { id: 1 }, Rung::Chain { ids: vec![1, 2] }] {
        route.legs[0].path = LegPath::Ladder {
            rungs: vec![rung],
            direct_fallback: false,
        };
        assert!(route.legacy_policy().is_none());
    }
    assert!(
        super::tests::route(&[50, 50], Failover::Redistribute)
            .legacy_policy()
            .is_none()
    );
}

#[test]
fn reference_validation_catches_overlap_and_udp_chains() {
    let egresses = HashMap::from([(0, EgressInterface::system())]);
    let mut profiles = HashMap::from([
        (1, profile(1, ProxyKind::Socks5)),
        (2, profile(2, ProxyKind::Socks5)),
    ]);
    let pools = HashMap::from([(
        1,
        ProxyPool {
            id: 1,
            name: "Region".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![1, 2],
            enabled: true,
        },
    )]);
    let mut route = route(&[100], Failover::Redistribute);
    route.legs[0].path = LegPath::Ladder {
        rungs: vec![Rung::Pool { id: 1 }, Rung::Proxy { id: 2 }],
        direct_fallback: false,
    };
    assert_eq!(
        route
            .validate_references(&egresses, &profiles, &pools)
            .unwrap_err(),
        NetworkRefusal::RouteProxyRepeated
    );
    route.legs[0].path = LegPath::Ladder {
        rungs: vec![Rung::Chain { ids: vec![1, 2] }],
        direct_fallback: false,
    };
    profiles.get_mut(&2).unwrap().kind = ProxyKind::WireGuard;
    assert_eq!(
        route
            .validate_references(&egresses, &profiles, &pools)
            .unwrap_err(),
        NetworkRefusal::RouteChainTransport
    );
    profiles.get_mut(&2).unwrap().kind = ProxyKind::Socks5;
    assert!(
        route
            .validate_references(&egresses, &profiles, &pools)
            .is_ok()
    );
    route.legs[0].egress_id = 7;
    assert_eq!(
        route
            .validate_references(&egresses, &profiles, &pools)
            .unwrap_err(),
        NetworkRefusal::RouteEgressMissing
    );
}

#[test]
fn a_wireguard_hop_may_sit_only_on_the_egress_or_another_wireguard_hop() {
    let egresses = HashMap::from([(0, EgressInterface::system())]);
    let profiles = HashMap::from([
        (1, profile(1, ProxyKind::WireGuard)),
        (2, profile(2, ProxyKind::WireGuard)),
        (3, profile(3, ProxyKind::Ssh)),
        (4, profile(4, ProxyKind::HttpConnect)),
        (5, profile(5, ProxyKind::Http3Connect)),
        (6, profile(6, ProxyKind::WireGuard)),
    ]);
    let pools = HashMap::new();
    let check = |ids: &[u32]| {
        let mut route = route(&[100], Failover::Redistribute);
        route.legs[0].path = LegPath::Ladder {
            rungs: vec![Rung::Chain { ids: ids.to_vec() }],
            direct_fallback: false,
        };
        route.validate_references(&egresses, &profiles, &pools)
    };
    for accepted in [
        &[1, 2][..],
        &[1, 2, 3],
        &[1, 2, 4],
        &[1, 2, 6],
        &[5, 3],
        &[1, 3, 4],
    ] {
        assert!(check(accepted).is_ok(), "{accepted:?}");
    }
    // WireGuard never rides a stream proxy, and HTTP/3 rides nothing.
    for refused in [
        &[4, 1][..],
        &[3, 1],
        &[1, 3, 2],
        &[1, 5],
        &[2, 1, 5],
        &[5, 1],
    ] {
        assert_eq!(
            check(refused).unwrap_err(),
            NetworkRefusal::RouteChainTransport,
            "{refused:?}"
        );
    }
    assert_eq!(
        check(&[1, 2, 1]).unwrap_err(),
        NetworkRefusal::RouteProxyRepeated
    );
}

#[test]
fn a_stacked_wireguard_hop_is_its_own_instance() {
    let profiles = HashMap::from([
        (1, profile(1, ProxyKind::WireGuard)),
        (2, profile(2, ProxyKind::WireGuard)),
    ]);
    let ladder = |rung: Rung| {
        let mut route = route(&[100], Failover::Redistribute);
        route.legs[0].path = LegPath::Ladder {
            rungs: vec![rung],
            direct_fallback: false,
        };
        route
    };
    // The chain's lower hop is the same tunnel as the first route's; its
    // upper hop rides on it and is a second tunnel apart from the third's.
    let routes = [
        ladder(Rung::Proxy { id: 1 }),
        ladder(Rung::Chain { ids: vec![1, 2] }),
        ladder(Rung::Proxy { id: 2 }),
    ];
    let pools = HashMap::new();
    assert!(validate_instance_budget(&routes, &profiles, &pools, 3).is_ok());
    let error = validate_instance_budget(&routes, &profiles, &pools, 2).unwrap_err();
    assert_eq!(
        error,
        NetworkRefusal::WireGuardInstanceLimit {
            required: 3,
            limit: 2
        }
    );
    assert!(
        error
            .to_string()
            .contains("require 3 WireGuard instances × 516 MiB = 1548 MiB"),
        "{error}"
    );
}

fn ladder_on(egress_id: u32, rung: Rung) -> Route {
    let mut route = route(&[100], Failover::Redistribute);
    route.legs[0].egress_id = egress_id;
    route.legs[0].path = LegPath::Ladder {
        rungs: vec![rung],
        direct_fallback: false,
    };
    route
}

#[test]
fn a_wireguard_proxy_reaches_one_egress_by_only_one_path() {
    let profiles: HashMap<_, _> = (1..=3)
        .map(|id| (id, profile(id, ProxyKind::WireGuard)))
        .collect();
    let pools = HashMap::from([(
        7,
        ProxyPool {
            id: 7,
            name: "pool".into(),
            kind: ProxyKind::WireGuard,
            member_ids: vec![2],
            enabled: true,
        },
    )]);
    let check = |routes: &[Route]| validate_wireguard_paths(routes, &profiles, &pools);
    // The lower hop of a chain is the same session as the proxy used
    // directly, so sharing it is fine, as is the same path twice.
    assert!(
        check(&[
            ladder_on(0, Rung::Proxy { id: 1 }),
            ladder_on(0, Rung::Chain { ids: vec![1, 2] }),
            ladder_on(0, Rung::Chain { ids: vec![1, 2, 3] }),
            ladder_on(0, Rung::Chain { ids: vec![1, 2] }),
        ])
        .is_ok()
    );
    // Another egress is another connection to the server.
    assert!(
        check(&[
            ladder_on(0, Rung::Chain { ids: vec![1, 2] }),
            ladder_on(5, Rung::Proxy { id: 2 }),
            ladder_on(6, Rung::Chain { ids: vec![3, 2] }),
        ])
        .is_ok()
    );
    for (routes, paths) in [
        (
            vec![
                ladder_on(0, Rung::Proxy { id: 2 }),
                ladder_on(0, Rung::Chain { ids: vec![1, 2] }),
            ],
            "(proxy 1 → proxy 2 and proxy 2)",
        ),
        (
            vec![
                ladder_on(0, Rung::Chain { ids: vec![1, 2] }),
                ladder_on(0, Rung::Chain { ids: vec![3, 2] }),
            ],
            "(proxy 1 → proxy 2 and proxy 3 → proxy 2)",
        ),
        (
            vec![
                ladder_on(0, Rung::Pool { id: 7 }),
                ladder_on(0, Rung::Chain { ids: vec![1, 2] }),
            ],
            "(proxy 1 → proxy 2 and proxy 2)",
        ),
    ] {
        let refusal = check(&routes).unwrap_err();
        assert_eq!(refusal.code().as_str(), "WIREGUARD_PROXY_PATH_CONFLICT");
        let error = refusal.to_string();
        assert!(
            error.starts_with("WireGuard proxy 2 is used on egress 0 by two different paths"),
            "{error}"
        );
        assert!(error.contains(paths), "{error}");
    }
}

#[test]
fn carried_wireguard_sizing_respects_capacity_and_resolved_address_family() {
    use weaver_tunnel::wireguard::carried_mtu;
    let v4 = "192.0.2.1".parse().unwrap();
    let v6 = "2001:db8::1".parse().unwrap();
    for (configured, carrier, endpoint, expected) in [
        (1280, 1280, v4, 1216),
        (1280, 1280, v6, 1200),
        (1420, 1280, v4, 1216),
        (1280, 1420, v4, 1280),
        (1420, 1420, v4, 1360),
        (1420, 1420, v6, 1328),
    ] {
        assert_eq!(
            carried_mtu(configured, carrier, endpoint).unwrap(),
            expected,
            "configured {configured}, carrier {carrier}, endpoint {endpoint}"
        );
    }
    let mut carrier = 1280;
    for expected in [1216, 1152, 1088] {
        carrier = carried_mtu(1280, carrier, v4).unwrap();
        assert_eq!(carrier, expected);
    }
}

#[test]
fn system_egress_is_unique_and_immutable() {
    let mut egress = EgressInterface::system();
    assert!(egress.validate().is_ok());
    egress.enabled = false;
    assert!(egress.validate().is_err());
    egress.enabled = true;
    egress.id = 1;
    assert!(egress.validate().is_err());
    egress.binding = EgressBinding::SourceAddress {
        address: "0.0.0.0".parse().unwrap(),
    };
    assert!(egress.validate().is_err());
    egress.binding = EgressBinding::SourceAddress {
        address: "192.0.2.1".parse().unwrap(),
    };
    assert!(egress.validate().is_ok());
}

#[test]
fn stored_policy_without_direct_permission_fails_closed() {
    let policy: RoutingPolicy = weaver_json::from_str(r#"{"proxyIds":[1]}"#).unwrap();
    assert!(!policy.allow_direct);
    assert!(matches!(
        policy.route().legs[0].path,
        LegPath::Ladder {
            direct_fallback: false,
            ..
        }
    ));
    assert!(RoutingPolicy::default().allow_direct);
}

fn torrent_ladder(rungs: Vec<Rung>, direct_fallback: bool) -> Route {
    Route {
        legs: vec![RouteLeg {
            egress_id: 3,
            weight: 100,
            path: LegPath::Ladder {
                rungs,
                direct_fallback,
            },
        }],
        failover: Failover::Hold,
    }
}

#[test]
fn a_torrent_route_of_one_exit_is_itself() {
    let torrent = Consumer::Torrent(TorrentScope::Default);
    let one_rung = torrent_ladder(vec![Rung::Pool { id: 7 }], false);
    let direct = route(&[100], Failover::Redistribute);
    for saved in [one_rung, direct] {
        let exits = torrent.exits(&saved);
        assert_eq!(exits, saved);
        let binding = EgressBinding::System;
        assert_eq!(
            crate::proxies::session_key::RouteKey::of(3, &binding, &exits.legs[0].path),
            crate::proxies::session_key::RouteKey::of(3, &binding, &saved.legs[0].path),
            "the session key is the one before exits"
        );
    }
}

#[test]
fn a_torrent_ladder_is_one_exit_per_rung_then_its_direct_fallback() {
    let torrent = Consumer::Torrent(TorrentScope::Category(4));
    let (a, b) = (Rung::Proxy { id: 1 }, Rung::Chain { ids: vec![2, 3] });
    let saved = torrent_ladder(vec![a.clone(), b.clone()], true);
    let exits = torrent.exits(&saved);
    let single = |rung: &Rung| LegPath::Ladder {
        rungs: vec![rung.clone()],
        direct_fallback: false,
    };
    assert_eq!(
        exits.legs,
        vec![
            RouteLeg {
                egress_id: 3,
                weight: 34,
                path: single(&a),
            },
            RouteLeg {
                egress_id: 3,
                weight: 33,
                path: single(&b),
            },
            RouteLeg {
                egress_id: 3,
                weight: 33,
                path: LegPath::Direct,
            },
        ]
    );
    assert_eq!(exits.failover, saved.failover);
    exits.validate_allocation().unwrap();
    let binding = EgressBinding::System;
    let keys: Vec<_> = exits
        .legs
        .iter()
        .map(|leg| crate::proxies::session_key::RouteKey::of(3, &binding, &leg.path))
        .collect();
    assert_eq!(
        keys[0],
        crate::proxies::session_key::RouteKey::of(3, &binding, &single(&a))
    );
    assert_eq!(
        keys[1],
        crate::proxies::session_key::RouteKey::of(3, &binding, &single(&b))
    );
    assert_eq!(
        keys[2],
        crate::proxies::session_key::RouteKey::of(3, &binding, &LegPath::Direct)
    );
    // Any other consumer's route is its own.
    assert_eq!(Consumer::Outbound.exits(&saved), saved);
}

#[test]
fn eight_torrent_exits_split_the_weight_with_the_remainder_on_the_first() {
    let torrent = Consumer::Torrent(TorrentScope::Default);
    let rungs: Vec<_> = (1..=7).map(|id| Rung::Proxy { id }).collect();
    let exits = torrent.exits(&torrent_ladder(rungs, true));
    let weights: Vec<u8> = exits.legs.iter().map(|leg| leg.weight).collect();
    assert_eq!(weights, vec![16, 12, 12, 12, 12, 12, 12, 12]);
    exits.validate_allocation().unwrap();
    let two = torrent.exits(&torrent_ladder(vec![Rung::Proxy { id: 1 }], true));
    let weights: Vec<u8> = two.legs.iter().map(|leg| leg.weight).collect();
    assert_eq!(weights, vec![50, 50]);
}

#[test]
fn a_torrent_route_is_one_leg_of_at_most_eight_exits() {
    let torrent = Consumer::Torrent(TorrentScope::Default);
    let rungs = |count: u32| (1..=count).map(|id| Rung::Proxy { id }).collect::<Vec<_>>();
    for (saved, refused) in [
        (torrent_ladder(rungs(2), false), None),
        (torrent_ladder(rungs(1), true), None),
        (torrent_ladder(rungs(2), true), None),
        (torrent_ladder(rungs(8), false), None),
        (torrent_ladder(rungs(7), true), None),
        (
            torrent_ladder(rungs(8), true),
            Some(TorrentRouteFault::Exits),
        ),
        (
            route(&[50, 50], Failover::Hold),
            Some(TorrentRouteFault::Legs),
        ),
    ] {
        assert_eq!(
            torrent.validate_route(&saved).err(),
            refused.map(NetworkRefusal::TorrentRouteExit),
            "{saved:?}"
        );
    }
}

fn chain_route(rung: Rung) -> Route {
    Route {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![rung],
                direct_fallback: false,
            },
        }],
        failover: Failover::Redistribute,
    }
}

// An I2P proxy takes the router's default tunnels, keeps them only for its
// own kind, refuses each value out of range by its code, and takes no
// credentials.
#[test]
fn an_i2p_proxy_takes_default_tunnels_and_refuses_values_out_of_range() {
    let mut i2p = profile(1, ProxyKind::I2p);
    i2p.port = DEFAULT_I2P_SAM_PORT;
    assert_eq!(i2p.i2p_tunnels(), Some(I2pTunnels::default()));
    assert_eq!(
        I2pTunnels::default(),
        I2pTunnels {
            inbound_quantity: 3,
            outbound_quantity: 3,
            inbound_length: 3,
            outbound_length: 3,
            inbound_length_variance: 0,
            outbound_length_variance: 0,
        }
    );
    assert_eq!(i2p.validate(), Ok(()));
    // The bounds themselves are taken.
    for tunnels in [
        I2pTunnels {
            inbound_quantity: 1,
            outbound_quantity: 16,
            inbound_length: 0,
            outbound_length: 7,
            inbound_length_variance: -7,
            outbound_length_variance: 7,
        },
        I2pTunnels {
            inbound_quantity: 16,
            outbound_quantity: 1,
            inbound_length: 7,
            outbound_length: 0,
            inbound_length_variance: 7,
            outbound_length_variance: -7,
        },
    ] {
        i2p.i2p = Some(tunnels);
        assert_eq!(i2p.validate(), Ok(()), "{tunnels:?}");
    }
    let base = I2pTunnels::default();
    for (tunnels, refusal) in [
        (
            I2pTunnels {
                inbound_quantity: 0,
                ..base
            },
            NetworkRefusal::ProxyI2pQuantityRange,
        ),
        (
            I2pTunnels {
                outbound_quantity: 17,
                ..base
            },
            NetworkRefusal::ProxyI2pQuantityRange,
        ),
        (
            I2pTunnels {
                inbound_length: 8,
                ..base
            },
            NetworkRefusal::ProxyI2pLengthRange,
        ),
        (
            I2pTunnels {
                outbound_length: 8,
                ..base
            },
            NetworkRefusal::ProxyI2pLengthRange,
        ),
        (
            I2pTunnels {
                inbound_length_variance: -8,
                ..base
            },
            NetworkRefusal::ProxyI2pVarianceRange,
        ),
        (
            I2pTunnels {
                outbound_length_variance: 8,
                ..base
            },
            NetworkRefusal::ProxyI2pVarianceRange,
        ),
    ] {
        i2p.i2p = Some(tunnels);
        // Nothing is clamped: the settings are refused as given.
        assert_eq!(i2p.validate_config(), Err(refusal.clone()), "{tunnels:?}");
        assert_eq!(i2p.validate(), Err(refusal), "{tunnels:?}");
    }
    i2p.i2p = None;
    i2p.secrets.username = Some("someone".into());
    assert_eq!(
        i2p.validate(),
        Err(NetworkRefusal::ProxyI2pCredentialUnsupported)
    );
    i2p.secrets = Default::default();
    // It lists no DNS servers of its own: the router answers.
    i2p.dns_servers = vec!["192.0.2.53".parse().unwrap()];
    assert_eq!(i2p.validate(), Err(NetworkRefusal::ProxyDnsServerInvalid));
    i2p.dns_servers.clear();
    assert!(i2p.tunnel_dns().is_empty());

    // Another kind keeps no tunnel settings.
    let mut socks = profile(2, ProxyKind::Socks5);
    socks.i2p = Some(I2pTunnels {
        inbound_quantity: 0,
        ..base
    });
    assert_eq!(socks.i2p_tunnels(), None);
    assert_eq!(socks.validate(), Ok(()));
}

// An I2P profile's tunnels round-trip through the stored settings, and a
// profile of another kind stores none, so its stored form is unchanged.
#[test]
fn i2p_tunnels_round_trip_through_the_stored_settings() {
    let mut i2p = profile(1, ProxyKind::I2p);
    i2p.i2p = Some(I2pTunnels {
        inbound_quantity: 5,
        outbound_quantity: 2,
        inbound_length: 1,
        outbound_length: 4,
        inbound_length_variance: -2,
        outbound_length_variance: 3,
    });
    let stored = weaver_json::to_string(&i2p).unwrap();
    assert!(stored.contains(r#""kind":"I2p""#), "{stored}");
    assert!(
        stored.contains(r#""i2p":{"inboundQuantity":5,"outboundQuantity":2,"inboundLength":1,"outboundLength":4,"inboundLengthVariance":-2,"outboundLengthVariance":3}"#),
        "{stored}"
    );
    let read: ProxyProfile = weaver_json::from_str(&stored).unwrap();
    assert_eq!(read.kind, ProxyKind::I2p);
    assert_eq!(read.i2p, i2p.i2p);

    let socks = weaver_json::to_string(&profile(2, ProxyKind::Socks5)).unwrap();
    assert!(!socks.contains("i2p"), "{socks}");
    // An I2P profile stored without tunnels reads with the defaults.
    let mut bare = profile(3, ProxyKind::I2p);
    bare.i2p = None;
    let read: ProxyProfile =
        weaver_json::from_str(&weaver_json::to_string(&bare).unwrap()).unwrap();
    assert_eq!(read.i2p_tunnels(), Some(I2pTunnels::default()));
    // Saving the same settings keeps the revision.
    assert_eq!(i2p.saved_revision(Some(&i2p)), Some(i2p.revision));
    let mut changed = i2p.clone();
    changed.i2p = Some(I2pTunnels::default());
    assert_eq!(changed.saved_revision(Some(&i2p)), Some(i2p.revision + 1));
}

// An I2P proxy's mode: a profile stored before the mode existed reads as
// External and keeps its stored form and revision. Only a built-in I2P
// profile runs without a SAM endpoint.
#[test]
fn an_i2p_proxy_is_external_unless_stored_built_in() {
    let mut i2p = profile(1, ProxyKind::I2p);
    i2p.port = DEFAULT_I2P_SAM_PORT;
    assert_eq!(i2p.i2p_mode, I2pMode::External);
    let stored = weaver_json::to_string(&i2p).unwrap();
    assert!(!stored.contains("i2p_mode"), "{stored}");
    let read: ProxyProfile = weaver_json::from_str(&stored).unwrap();
    assert_eq!(read.i2p_mode, I2pMode::External);
    assert_eq!(i2p.check_i2p_mode(), Ok(()));
    assert_eq!(i2p.validate(), Ok(()));

    let mut built_in = i2p.clone();
    built_in.i2p_mode = I2pMode::BuiltIn;
    built_in.host.clear();
    built_in.port = 0;
    let stored = weaver_json::to_string(&built_in).unwrap();
    assert!(stored.contains(r#""i2p_mode":"BuiltIn""#), "{stored}");
    let read: ProxyProfile = weaver_json::from_str(&stored).unwrap();
    assert_eq!(read.i2p_mode, I2pMode::BuiltIn);
    if cfg!(target_pointer_width = "32") {
        assert_eq!(
            built_in.validate(),
            Err(NetworkRefusal::ProxyI2pBuiltinUnavailable)
        );
        return;
    }
    assert_eq!(built_in.check_i2p_mode(), Ok(()));
    assert_eq!(built_in.validate_config(), Ok(()));
    assert_eq!(built_in.validate(), Ok(()));
    let mut invalid = built_in.clone();
    invalid.port = DEFAULT_I2P_SAM_PORT;
    assert_eq!(
        invalid.validate(),
        Err(NetworkRefusal::ProxyEndpointInvalid)
    );
    invalid.port = 0;
    invalid.i2p = Some(I2pTunnels {
        inbound_length: 0,
        ..Default::default()
    });
    assert_eq!(invalid.validate(), Err(NetworkRefusal::ProxyI2pLengthRange));
    invalid.i2p = Some(I2pTunnels {
        outbound_length: 7,
        outbound_length_variance: -2,
        ..Default::default()
    });
    assert_eq!(
        invalid.validate(),
        Err(NetworkRefusal::ProxyI2pVarianceRange)
    );
    // Changing the mode is a change of settings.
    assert_eq!(built_in.saved_revision(Some(&i2p)), Some(i2p.revision + 1));

    let mut socks = profile(2, ProxyKind::Socks5);
    socks.i2p_mode = I2pMode::BuiltIn;
    assert_eq!(
        socks.validate(),
        Err(NetworkRefusal::ProxyI2pBuiltinUnavailable)
    );
}

#[test]
fn built_in_proxies_share_only_identical_underlying_routes_and_names() {
    let mut profiles = std::collections::HashMap::new();
    for id in [1, 2] {
        let mut p = profile(id, ProxyKind::I2p);
        p.i2p_mode = I2pMode::BuiltIn;
        profiles.insert(id, p);
    }
    let route = |egress_id, ids| Route {
        legs: vec![RouteLeg {
            egress_id,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Chain { ids }],
                direct_fallback: false,
            },
        }],
        failover: Default::default(),
    };
    let a = route(0, vec![9, 1]);
    let b = route(0, vec![9, 2]);
    let pools = Default::default();
    assert_eq!(
        validate_builtin_paths(&[a.clone(), b.clone()], &profiles, &pools),
        Ok(())
    );
    for other in [
        route(1, vec![9, 2]),
        route(0, vec![7, 2]),
        route(0, vec![2]),
    ] {
        assert_eq!(
            validate_builtin_paths(&[a.clone(), other], &profiles, &pools),
            Err(NetworkRefusal::BuiltInRouterPathConflict)
        );
    }
    profiles.get_mut(&2).unwrap().dns_profile_id += 1;
    assert_eq!(
        validate_builtin_paths(&[a, b], &profiles, &pools),
        Err(NetworkRefusal::BuiltInRouterPathConflict)
    );
}

// An I2P proxy ends every chain it is in: it may sit above other proxies,
// and nothing sits above it. Alone or in a pool, it is a hop of its own.
#[test]
fn an_i2p_proxy_is_only_the_last_hop_of_a_chain() {
    let egresses = HashMap::from([(0, EgressInterface::system())]);
    let profiles = HashMap::from([
        (1, profile(1, ProxyKind::I2p)),
        (2, profile(2, ProxyKind::Socks5)),
        (3, profile(3, ProxyKind::WireGuard)),
        (4, profile(4, ProxyKind::Ssh)),
        (5, profile(5, ProxyKind::I2p)),
    ]);
    let pools = HashMap::from([(
        7,
        ProxyPool {
            id: 7,
            name: "routers".into(),
            kind: ProxyKind::I2p,
            member_ids: vec![1, 5],
            enabled: true,
        },
    )]);
    let check = |rung: Rung| chain_route(rung).validate_references(&egresses, &profiles, &pools);
    assert_eq!(check(Rung::Proxy { id: 1 }), Ok(()));
    assert_eq!(check(Rung::Pool { id: 7 }), Ok(()));
    assert_eq!(check(Rung::Chain { ids: vec![2, 1] }), Ok(()));
    assert_eq!(check(Rung::Chain { ids: vec![3, 4, 1] }), Ok(()));
    for ids in [vec![1, 2], vec![1, 3], vec![2, 1, 4], vec![1, 5]] {
        assert_eq!(
            check(Rung::Chain { ids: ids.clone() }),
            Err(NetworkRefusal::RouteI2pLastHop),
            "{ids:?}"
        );
    }
}

// Only a torrent, feed or search route reaches an I2P proxy, alone, at the
// end of a chain or as a pool member; every other consumer's route is
// refused, naming it.
#[test]
fn only_a_torrent_feed_or_search_route_reaches_an_i2p_proxy() {
    let profiles = HashMap::from([
        (1, profile(1, ProxyKind::I2p)),
        (2, profile(2, ProxyKind::Socks5)),
    ]);
    let pools = HashMap::from([
        (
            7,
            ProxyPool {
                id: 7,
                name: "routers".into(),
                kind: ProxyKind::I2p,
                member_ids: vec![1],
                enabled: true,
            },
        ),
        (
            8,
            ProxyPool {
                id: 8,
                name: "gateways".into(),
                kind: ProxyKind::Socks5,
                member_ids: vec![2],
                enabled: true,
            },
        ),
    ]);
    let reaching = [
        Rung::Proxy { id: 1 },
        Rung::Chain { ids: vec![2, 1] },
        Rung::Pool { id: 7 },
    ];
    let others = [
        Consumer::Server(3),
        Consumer::Post(3),
        Consumer::Outbound,
        Consumer::SignIn,
        Consumer::Share(5),
        Consumer::ShareDiscovery,
    ];
    for rung in &reaching {
        let route = chain_route(rung.clone());
        for consumer in others {
            assert_eq!(
                consumer.validate_route_proxies(&route, &profiles, &pools),
                Err(NetworkRefusal::RouteI2pTorrentOnly(consumer)),
                "{rung:?} {consumer:?}"
            );
        }
        for consumer in [
            Consumer::Torrent(TorrentScope::Default),
            Consumer::Torrent(TorrentScope::Category(2)),
            Consumer::Torrent(TorrentScope::TrackerRule(5)),
            Consumer::Rss(4),
            Consumer::CrossSeedSearch,
            Consumer::I2pBrowsing,
        ] {
            assert_eq!(
                consumer.validate_route_proxies(&route, &profiles, &pools),
                Ok(()),
                "{rung:?} {consumer:?}"
            );
        }
    }
    for rung in [Rung::Proxy { id: 2 }, Rung::Pool { id: 8 }] {
        let route = chain_route(rung);
        for consumer in others {
            assert_eq!(
                consumer.validate_route_proxies(&route, &profiles, &pools),
                Ok(())
            );
        }
    }
    let direct = route(&[100], Failover::Redistribute);
    assert_eq!(
        Consumer::Outbound.validate_route_proxies(&direct, &profiles, &pools),
        Ok(())
    );
}

// A route that reaches I2P reaches nothing else: every rung ends in I2P, no leg goes direct, and no pool holds a clearnet proxy beside an I2P
// one.
#[test]
fn a_route_that_reaches_i2p_reaches_nothing_else() {
    let profiles = HashMap::from([
        (1, profile(1, ProxyKind::I2p)),
        (2, profile(2, ProxyKind::Socks5)),
        (3, profile(3, ProxyKind::I2p)),
    ]);
    let pool = |id, kind, member_ids| ProxyPool {
        id,
        name: format!("pool-{id}"),
        kind,
        member_ids,
        enabled: true,
    };
    let pools = HashMap::from([
        (7, pool(7, ProxyKind::I2p, vec![1, 3])),
        (8, pool(8, ProxyKind::Socks5, vec![2])),
        // Stored before its members were checked against its kind.
        (9, pool(9, ProxyKind::I2p, vec![3, 2])),
    ]);
    let ladder = |rungs: Vec<Rung>, direct_fallback| Route {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs,
                direct_fallback,
            },
        }],
        failover: Failover::Redistribute,
    };
    let check = |route: &Route| {
        let [torrent, others @ ..] = [
            Consumer::Torrent(TorrentScope::Default),
            Consumer::Rss(4),
            Consumer::CrossSeedSearch,
        ]
        .map(|consumer| consumer.validate_route_proxies(route, &profiles, &pools));
        for other in others {
            assert_eq!(other, torrent, "{route:?}");
        }
        torrent
    };
    for route in [
        ladder(vec![Rung::Proxy { id: 1 }, Rung::Pool { id: 7 }], false),
        ladder(
            vec![Rung::Chain { ids: vec![2, 1] }, Rung::Proxy { id: 3 }],
            false,
        ),
        // Clearnet only is no concern of this rule.
        ladder(vec![Rung::Proxy { id: 2 }, Rung::Pool { id: 8 }], true),
    ] {
        assert_eq!(check(&route), Ok(()), "{route:?}");
    }
    for route in [
        ladder(vec![Rung::Proxy { id: 1 }], true),
        ladder(vec![Rung::Proxy { id: 1 }, Rung::Proxy { id: 2 }], false),
        ladder(vec![Rung::Pool { id: 7 }, Rung::Pool { id: 8 }], false),
        ladder(
            vec![
                Rung::Chain { ids: vec![2, 1] },
                Rung::Chain { ids: vec![3, 2] },
            ],
            false,
        ),
        ladder(vec![Rung::Pool { id: 9 }], false),
        Route {
            legs: vec![
                RouteLeg {
                    egress_id: 0,
                    weight: 50,
                    path: LegPath::Ladder {
                        rungs: vec![Rung::Proxy { id: 1 }],
                        direct_fallback: false,
                    },
                },
                RouteLeg {
                    egress_id: 0,
                    weight: 50,
                    path: LegPath::Direct,
                },
            ],
            failover: Failover::Redistribute,
        },
    ] {
        assert_eq!(
            check(&route),
            Err(NetworkRefusal::RouteI2pNotMixed),
            "{route:?}"
        );
        // Another consumer is refused for reaching I2P at all.
        assert_eq!(
            Consumer::Outbound.validate_route_proxies(&route, &profiles, &pools),
            Err(NetworkRefusal::RouteI2pTorrentOnly(Consumer::Outbound)),
        );
    }
}

// A torrent holds the key of its route across restarts, so one route always
// has the same one.
#[test]
fn a_routes_session_key_does_not_change_between_releases() {
    use crate::proxies::session_key::{RouteKey, refused_key};

    let ladder = LegPath::Ladder {
        rungs: vec![Rung::Proxy { id: 7 }, Rung::Chain { ids: vec![1, 2] }],
        direct_fallback: true,
    };
    let named = EgressBinding::Interface {
        name: "t\u{fc}n\"0\\\u{7f}\n\u{2028}\u{1f310}/a".into(),
    };
    let address = EgressBinding::SourceAddress {
        address: "2001:db8::1".parse().unwrap(),
    };
    let keys = [
        RouteKey::of(0, &EgressBinding::System, &LegPath::Direct),
        RouteKey::of(3, &named, &ladder),
        RouteKey::member(u32::MAX, &address, 9),
        refused_key(&Route::from_legacy(&RoutingPolicy {
            proxy_ids: vec![1, 2],
            allow_direct: true,
            ..Default::default()
        })),
    ];
    assert_eq!(
        keys.each_ref().map(RouteKey::as_str),
        [
            "96dbfdc559c57275",
            "0da7bb309f724244",
            "04de4b782be65921",
            "71f2974a69c65eb5"
        ]
    );
}
