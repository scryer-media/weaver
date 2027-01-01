// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::proxies::ProxiesPersistenceQueries;
use crate::proxies::{ListedServer, ListedWire, ProxySecrets, RouteLeg, RoutingPolicy};
use crate::settings::repository::SettingsRepositoryQueries;
use weaver_server_db::persistence::WriteLabel;

fn refused<T: std::fmt::Debug>(result: Result<T, StateError>) -> &'static str {
    match result.unwrap_err() {
        StateError::Refused(refusal) => refusal.code.as_str(),
        other => panic!("not a refusal: {other}"),
    }
}

fn socks(db: &Database) -> u32 {
    db.save_proxy_profile(&ProxyProfile {
        dns_profile_id: 0,
        id: 0,
        name: "socks".into(),
        kind: ProxyKind::Socks5,
        enabled: true,
        host: "proxy.example".into(),
        port: 1080,
        dns_servers: vec![],
        tunnel_addresses: vec![],
        peer_public_key: None,
        mtu: 1280,
        keepalive_seconds: None,
        timeout_seconds: 30,
        host_key_fingerprint: None,
        natpmp: false,
        forwarded_port: None,
        i2p: None,
        i2p_mode: Default::default(),
        revision: 1,
        registered_dns_servers: None,
        secrets: ProxySecrets::default(),
    })
    .unwrap()
    .id
}

fn proxy_answers(system_fallback: bool) -> DnsProfile {
    DnsProfile {
        kind: crate::proxies::DnsProfileKind::Route,
        id: 0,
        name: "Proxy".into(),
        who: DnsWho::Proxy,
        transit: None,
        trust: DnsTrust::AsSent,
        server_list_id: None,
        system_fallback,
    }
}

// A route through `proxy` that falls back to direct, so one of its rungs
// has no proxy.
fn falls_back(proxy: u32, profile: u32) -> RoutingPolicy {
    RoutingPolicy {
        proxy_ids: vec![],
        allow_direct: false,
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id: proxy }],
                direct_fallback: true,
            },
        }],
        dns_profile_id: Some(profile),
        ..RoutingPolicy::default()
    }
}

#[test]
fn the_proxy_answers_a_stage_with_no_proxy_only_when_the_profile_falls_back() {
    let db = Database::open_in_memory().unwrap();
    let proxy = socks(&db);
    let strict = db.save_dns_profile(proxy_answers(false), true).unwrap();
    let fallback = db.save_dns_profile(proxy_answers(true), true).unwrap();
    assert!(!strict.system_fallback && fallback.system_fallback);

    assert_eq!(
        refused(db.save_proxy_routing_policy(Consumer::Server(1), &falls_back(proxy, strict.id))),
        "DNS_PROFILE_NEEDS_PROXY"
    );
    db.save_proxy_routing_policy(Consumer::Server(1), &falls_back(proxy, fallback.id))
        .unwrap();

    // Turning the fallback off under a route that needs it is refused, and
    // the saved profile keeps it on.
    let off = DnsProfile {
        system_fallback: false,
        ..fallback.clone()
    };
    assert_eq!(
        refused(db.save_dns_profile(off, false)),
        "DNS_PROFILE_NEEDS_PROXY"
    );
    assert_eq!(db.load_dns().unwrap().profile(fallback.id), Some(fallback));
}

#[test]
fn only_a_profile_where_the_proxy_answers_keeps_the_fallback() {
    let db = Database::open_in_memory().unwrap();
    let list = db
        .save_dns_server_list(
            DnsServerList {
                id: 0,
                name: "Listed".into(),
                servers: vec![ListedServer {
                    address: "192.0.2.53:53".parse().unwrap(),
                    wire: ListedWire::Plain,
                }],
            },
            true,
        )
        .unwrap();
    let weaver = db
        .save_dns_profile(
            DnsProfile {
                who: DnsWho::Weaver,
                server_list_id: Some(list.id),
                ..proxy_answers(true)
            },
            true,
        )
        .unwrap();
    assert!(!weaver.system_fallback);
    assert!(
        !db.load_dns()
            .unwrap()
            .profile(weaver.id)
            .unwrap()
            .system_fallback
    );
}

#[test]
fn a_profile_in_use_names_every_stored_route_even_one_whose_key_cannot_be_read() {
    let db = Database::open_in_memory().unwrap();
    let proxy = socks(&db);
    let profile = db.save_dns_profile(proxy_answers(true), true).unwrap();
    db.save_proxy_routing_policy(Consumer::Server(3), &falls_back(proxy, profile.id))
        .unwrap();
    let store = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
            Box::pin(async move {
                tx.execute(
                    "INSERT INTO proxy_routes (consumer, policy, dns_profile_id) VALUES ({}, {}, {})",
                    &[
                        SqlArg::Text("server:x".into()),
                        SqlArg::Text("{}".into()),
                        SqlArg::I64(i64::from(profile.id)),
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap();

    let StateError::Refused(refusal) = db.delete_dns_profile(profile.id).unwrap_err() else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "DNS_PROFILE_IN_USE");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "routes": ["server:3", "server:x"], "proxies": [] })
    );
    assert_eq!(db.dns_profile(profile.id).unwrap(), Some(profile));
}

#[test]
fn a_profile_is_read_by_id_the_system_profile_included() {
    let db = Database::open_in_memory().unwrap();
    let profile = db.save_dns_profile(proxy_answers(true), true).unwrap();

    assert_eq!(
        db.dns_profile(SYSTEM_DNS_PROFILE_ID).unwrap(),
        Some(DnsProfile::system())
    );
    assert_eq!(db.dns_profile(profile.id).unwrap(), Some(profile.clone()));
    assert_eq!(db.dns_profile(profile.id + 1).unwrap(), None);
}

#[test]
fn the_users_of_a_list_are_only_the_profiles_naming_it() {
    let db = Database::open_in_memory().unwrap();
    let list = |name: &str| {
        db.save_dns_server_list(
            DnsServerList {
                id: 0,
                name: name.into(),
                servers: vec![ListedServer {
                    address: "192.0.2.53:53".parse().unwrap(),
                    wire: ListedWire::Plain,
                }],
            },
            true,
        )
        .unwrap()
        .id
    };
    let (first, second, unused) = (list("First"), list("Second"), list("Unused"));
    for (name, list) in [("Zeta", first), ("Alpha", first), ("Beta", second)] {
        db.save_dns_profile(
            DnsProfile {
                name: name.into(),
                who: DnsWho::Weaver,
                server_list_id: Some(list),
                ..proxy_answers(false)
            },
            true,
        )
        .unwrap();
    }

    let users = db.dns_list_users(&[first, unused, first]).unwrap();

    assert_eq!(
        users,
        HashMap::from([(first, vec!["Alpha".to_string(), "Zeta".to_string()])])
    );
    assert!(db.dns_list_users(&[]).unwrap().is_empty());
}

// A WireGuard proxy at `host` whose tunnel lists `dns_servers`.
fn wireguard(db: &Database, host: &str, dns_servers: &[&str]) -> u32 {
    use base64::Engine;
    let key = |seed: u8| base64::engine::general_purpose::STANDARD.encode([seed; 32]);
    // Each one under an id of its own, after any proxies already saved.
    let id = u32::try_from(db.list_proxy_profiles().unwrap().len()).unwrap() + 1;
    db.save_proxy_profile(&ProxyProfile {
        dns_profile_id: 0,
        id,
        name: format!("wg {host}"),
        kind: ProxyKind::WireGuard,
        enabled: true,
        host: host.into(),
        port: 51820,
        dns_servers: dns_servers.iter().map(|ip| ip.parse().unwrap()).collect(),
        tunnel_addresses: vec!["10.63.0.2/32".into()],
        peer_public_key: Some(key(11)),
        mtu: 1280,
        keepalive_seconds: None,
        timeout_seconds: 30,
        host_key_fingerprint: None,
        natpmp: false,
        forwarded_port: None,
        i2p: None,
        i2p_mode: Default::default(),
        revision: 1,
        registered_dns_servers: None,
        secrets: ProxySecrets {
            private_key: Some(key(1)),
            ..Default::default()
        },
    })
    .unwrap()
    .id
}

// A route through `proxy` alone, on DNS profile `profile`.
fn only_through(proxy: u32, profile: u32) -> RoutingPolicy {
    let mut route = falls_back(proxy, profile);
    route.legs[0].path = LegPath::Ladder {
        rungs: vec![Rung::Proxy { id: proxy }],
        direct_fallback: false,
    };
    route
}

#[test]
fn validating_the_proxys_answers_is_refused_on_any_stage_not_ending_at_wireguard() {
    let db = Database::open_in_memory().unwrap();
    let tunnel = wireguard(&db, "192.0.2.9", &["10.64.0.1"]);
    let validating = db
        .save_dns_profile(
            DnsProfile {
                trust: DnsTrust::Validate,
                ..proxy_answers(true)
            },
            true,
        )
        .unwrap();
    db.save_proxy_routing_policy(Consumer::Server(1), &only_through(tunnel, validating.id))
        .unwrap();
    // A direct fallback is a stage the host answers, fallback flag or not.
    assert_eq!(
        refused(
            db.save_proxy_routing_policy(Consumer::Server(2), &falls_back(tunnel, validating.id))
        ),
        "DNS_PROFILE_NEEDS_WIREGUARD"
    );
    // A direct leg too.
    let direct = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Direct,
        }],
        ..only_through(tunnel, validating.id)
    };
    assert_eq!(
        refused(db.save_proxy_routing_policy(Consumer::Server(2), &direct)),
        "DNS_PROFILE_NEEDS_WIREGUARD"
    );
}

#[test]
fn the_proxy_answering_at_a_wireguard_proxy_with_no_dns_servers_is_refused_naming_it() {
    let db = Database::open_in_memory().unwrap();
    let silent = wireguard(&db, "192.0.2.9", &[]);
    let proxy = db.save_dns_profile(proxy_answers(false), true).unwrap();
    let StateError::Refused(refusal) = db
        .save_proxy_routing_policy(Consumer::Server(1), &only_through(silent, proxy.id))
        .unwrap_err()
    else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "DNS_PROFILE_NEEDS_TUNNEL_DNS");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "proxies": [silent], "routes": ["server:1"] })
    );

    // With servers listed, the route saves; taking them away is refused on
    // the proxy's save.
    let listing = wireguard(&db, "192.0.2.10", &["10.64.0.1", "10.64.0.2"]);
    db.save_proxy_routing_policy(Consumer::Server(1), &only_through(listing, proxy.id))
        .unwrap();
    let mut emptied = db
        .list_proxy_profiles()
        .unwrap()
        .into_iter()
        .find(|saved| saved.id == listing)
        .unwrap();
    emptied.dns_servers.clear();
    emptied.revision += 1;
    assert_eq!(
        refused(db.save_proxy_profile(&emptied)),
        "DNS_PROFILE_NEEDS_TUNNEL_DNS"
    );
}

// Routes on different DNS profiles through one WireGuard proxy whose
// endpoint is a name all save: the proxy's own profile finds its address,
// so how each route names what it dials does not touch the session.
#[test]
fn routes_on_different_profiles_through_one_named_proxy_all_save() {
    let db = Database::open_in_memory().unwrap();
    let tunnel = wireguard(&db, "vpn.example", &["10.64.0.1"]);
    let list = plain_list(&db, "Listed", &["192.0.2.53:53"]);
    let listed = weaver_on(&db, "Listed", list.id, DnsTrust::AsSent);
    let validating = weaver_on(&db, "Validating", list.id, DnsTrust::Validate);
    let proxy = db.save_dns_profile(proxy_answers(false), true).unwrap();
    for (consumer, profile) in [
        (Consumer::Server(1), SYSTEM_DNS_PROFILE_ID),
        (Consumer::Server(2), proxy.id),
        (Consumer::Rss(1), listed.id),
        (Consumer::Rss(2), validating.id),
    ] {
        db.save_proxy_routing_policy(consumer, &only_through(tunnel, profile))
            .unwrap();
    }
}

// A proxy name profile, on which Weaver asks `list` from the egress.
fn proxy_name_on(db: &Database, list: u32) -> DnsProfile {
    db.save_dns_profile(
        DnsProfile {
            kind: DnsProfileKind::ProxyName,
            name: "Proxy address".into(),
            who: DnsWho::Weaver,
            server_list_id: Some(list),
            transit: Some(crate::proxies::DnsTransit::Egress),
            ..proxy_answers(false)
        },
        true,
    )
    .unwrap()
}

#[cfg(target_pointer_width = "64")]
#[tokio::test]
async fn built_in_dns_selection_is_atomic_and_unambiguous() {
    use weaver_server_db::persistence::{
        encryption::EncryptionKey,
        i2p::{Settings, SqlRouterStore},
    };

    let mut db = Database::open_in_memory().unwrap();
    let key = EncryptionKey::generate();
    db.set_encryption_key(key.clone());
    let store = SqlRouterStore::new(db.datastore(), &key).unwrap();
    let list = plain_list(&db, "Listed", &["192.0.2.53:53"]);
    let first = proxy_name_on(&db, list.id);
    let second = db
        .save_dns_profile(
            DnsProfile {
                name: "Other".into(),
                id: 0,
                ..first.clone()
            },
            true,
        )
        .unwrap();
    socks(&db);
    let mut profile = db.list_proxy_profiles().unwrap().remove(0);
    profile.kind = ProxyKind::I2p;
    profile.i2p_mode = crate::proxies::I2pMode::BuiltIn;
    profile.host.clear();
    profile.port = 0;
    profile.revision += 1;
    let confirmed = crate::proxies::I2pFirstEnable {
        egress_id: 0,
        proxy_ids: vec![],
        dns_profile_id: first.id,
    };
    db.save_first_i2p_router(&profile, &confirmed).unwrap();
    // The router and the proxy take the profile confirmed.
    let settings = store.settings().await.unwrap();
    assert!(
        settings
            == Settings {
                dns_profile_id: Some(i64::from(first.id)),
                ..Default::default()
            }
    );
    assert_eq!(
        db.list_proxy_profiles().unwrap()[0].dns_profile_id,
        first.id
    );
    profile.dns_profile_id = second.id;
    db.save_proxy_profile(&profile).unwrap();
    assert_eq!(
        store.settings().await.unwrap().dns_profile_id,
        Some(i64::from(second.id))
    );
    let mut other = profile.clone();
    other.id += 1;
    other.dns_profile_id = first.id;
    assert_eq!(
        refused(db.save_proxy_profile(&other)),
        "I2P_BUILTIN_PATH_CONFLICT"
    );
    assert_eq!(db.list_proxy_profiles().unwrap().len(), 1);
    assert_eq!(
        store.settings().await.unwrap().dns_profile_id,
        Some(i64::from(second.id))
    );
    // System is a profile as any other.
    profile.dns_profile_id = 0;
    db.save_proxy_profile(&profile).unwrap();
    assert_eq!(db.list_proxy_profiles().unwrap()[0].dns_profile_id, 0);
    assert_eq!(store.settings().await.unwrap().dns_profile_id, Some(0));
    profile.dns_profile_id = second.id;
    db.save_proxy_profile(&profile).unwrap();
    // Turning I2P on gave I2P trackers a rule routed through the proxy: the
    // proxy is in use until that rule goes.
    assert_eq!(refused(db.delete_proxy_profile(profile.id)), "PROXY_IN_USE");
    for rule in db.list_tracker_rules().unwrap() {
        assert!(db.delete_tracker_rule(rule.id).unwrap());
    }
    db.delete_proxy_profile(profile.id).unwrap();
    assert_eq!(
        refused(db.delete_dns_profile(second.id)),
        "DNS_PROFILE_IN_USE"
    );
}

// A route selects System or a route profile, a proxy System or a proxy name
// profile; anything else is refused naming the kind expected. A profile a
// proxy uses is not deleted, and the refusal names the proxy.
#[test]
fn routes_and_proxies_select_only_profiles_of_their_kind() {
    let db = Database::open_in_memory().unwrap();
    let proxy = socks(&db);
    let list = plain_list(&db, "Listed", &["192.0.2.53:53"]);
    let route_profile = weaver_on(&db, "Listed", list.id, DnsTrust::AsSent);
    let name_profile = proxy_name_on(&db, list.id);
    assert_eq!(name_profile.kind, DnsProfileKind::ProxyName);

    let StateError::Refused(refusal) = db
        .save_proxy_routing_policy(Consumer::Server(1), &only_through(proxy, name_profile.id))
        .unwrap_err()
    else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "DNS_PROFILE_KIND");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "expected": "ROUTE" })
    );
    db.save_proxy_routing_policy(Consumer::Server(1), &only_through(proxy, route_profile.id))
        .unwrap();

    let mut saved = db.list_proxy_profiles().unwrap().remove(0);
    saved.dns_profile_id = route_profile.id;
    let StateError::Refused(refusal) = db.save_proxy_profile(&saved).unwrap_err() else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "DNS_PROFILE_KIND");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "expected": "PROXY_NAME" })
    );
    saved.dns_profile_id = name_profile.id;
    db.save_proxy_profile(&saved).unwrap();
    assert_eq!(
        db.list_proxy_profiles().unwrap()[0].dns_profile_id,
        name_profile.id
    );
    assert_eq!(db.dns_profile_proxy_counts().unwrap()[&name_profile.id], 1);

    // The kind stays as created.
    assert_eq!(
        refused(db.save_dns_profile(
            DnsProfile {
                kind: DnsProfileKind::Route,
                ..name_profile.clone()
            },
            false
        )),
        "DNS_PROFILE_KIND_IMMUTABLE"
    );
    let StateError::Refused(refusal) = db.delete_dns_profile(name_profile.id).unwrap_err() else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "DNS_PROFILE_IN_USE");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "routes": [], "proxies": [proxy] })
    );
}

// A proxy name profile is answered by the system or by listed servers asked
// from the egress, never by the proxy and never through it.
#[test]
fn a_proxy_name_profile_never_has_the_proxy_answer() {
    let db = Database::open_in_memory().unwrap();
    let list = plain_list(&db, "Listed", &["192.0.2.53:53"]);
    let name_profile = DnsProfile {
        kind: DnsProfileKind::ProxyName,
        name: "Listed".into(),
        who: DnsWho::Weaver,
        server_list_id: Some(list.id),
        transit: Some(crate::proxies::DnsTransit::Egress),
        ..proxy_answers(false)
    };
    for profile in [
        DnsProfile {
            id: 0,
            ..proxy_answers(false)
        },
        DnsProfile {
            id: 0,
            transit: Some(crate::proxies::DnsTransit::Proxy),
            ..name_profile.clone()
        },
    ] {
        assert_eq!(
            refused(db.save_dns_profile(
                DnsProfile {
                    kind: DnsProfileKind::ProxyName,
                    ..profile
                },
                true
            )),
            "DNS_PROFILE_PROXY_NAME_INVALID"
        );
    }
}

// A list of `addresses`, each asked in plain.
fn plain_list(db: &Database, name: &str, addresses: &[&str]) -> DnsServerList {
    db.save_dns_server_list(
        DnsServerList {
            id: 0,
            name: name.into(),
            servers: addresses
                .iter()
                .map(|address| ListedServer {
                    address: address.parse().unwrap(),
                    wire: ListedWire::Plain,
                })
                .collect(),
        },
        true,
    )
    .unwrap()
}

// A profile asking `list` over the egress, judged by `trust`.
fn weaver_on(db: &Database, name: &str, list: u32, trust: DnsTrust) -> DnsProfile {
    db.save_dns_profile(
        DnsProfile {
            name: name.into(),
            who: DnsWho::Weaver,
            server_list_id: Some(list),
            transit: Some(crate::proxies::DnsTransit::Egress),
            trust,
            ..proxy_answers(false)
        },
        true,
    )
    .unwrap()
}

// Points stored route `consumer` at `profile`, past every save check, as a
// store written by an older build could hold it.
fn store_profile(db: &Database, consumer: &str, profile: u32) {
    let datastore = db.datastore();
    let consumer = consumer.to_string();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            let consumer = consumer.clone();
            Box::pin(async move {
                tx.execute(
                    "UPDATE proxy_routes SET dns_profile_id = {} WHERE consumer = {}",
                    &[SqlArg::I64(i64::from(profile)), SqlArg::Text(consumer)],
                )
                .await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap();
}

// A fault a store holds, which no save lets through, refuses only the saves
// that touch it: a route, profile or list it does not involve still saves.
#[test]
fn a_stored_fault_refuses_only_the_saves_that_touch_it() {
    let db = Database::open_in_memory().unwrap();
    let silent = wireguard(&db, "192.0.2.9", &[]);
    let other = socks(&db);
    let proxy = db.save_dns_profile(proxy_answers(false), true).unwrap();
    let unrelated_list = plain_list(&db, "Unrelated", &["192.0.2.60:53"]);
    let unrelated = weaver_on(&db, "Unrelated", unrelated_list.id, DnsTrust::AsSent);
    db.save_proxy_routing_policy(
        Consumer::Server(1),
        &only_through(silent, SYSTEM_DNS_PROFILE_ID),
    )
    .unwrap();
    // The proxy answering at a WireGuard proxy that lists no DNS servers.
    store_profile(&db, "server:1", proxy.id);

    // An unrelated usenet route, its profile and its list still save.
    db.save_proxy_routing_policy(Consumer::Server(3), &only_through(other, unrelated.id))
        .unwrap();
    db.save_dns_profile(
        DnsProfile {
            name: "Unrelated again".into(),
            ..unrelated.clone()
        },
        false,
    )
    .unwrap();
    db.save_dns_server_list(
        DnsServerList {
            name: "Unrelated again".into(),
            ..unrelated_list
        },
        false,
    )
    .unwrap();

    // A save of the route, its profile or its proxy is refused.
    assert_eq!(
        refused(db.save_proxy_routing_policy(Consumer::Server(1), &only_through(silent, proxy.id))),
        "DNS_PROFILE_NEEDS_TUNNEL_DNS"
    );
    assert_eq!(
        refused(db.save_dns_profile(
            DnsProfile {
                name: "Proxy again".into(),
                ..proxy.clone()
            },
            false
        )),
        "DNS_PROFILE_NEEDS_TUNNEL_DNS"
    );
    let mut tunnel = db
        .list_proxy_profiles()
        .unwrap()
        .into_iter()
        .find(|saved| saved.id == silent)
        .unwrap();
    tunnel.revision += 1;
    tunnel.name = "renamed".into();
    assert_eq!(
        refused(db.save_proxy_profile(&tunnel)),
        "DNS_PROFILE_NEEDS_TUNNEL_DNS"
    );
    // Putting the stored route right saves.
    db.save_proxy_routing_policy(
        Consumer::Server(1),
        &only_through(silent, SYSTEM_DNS_PROFILE_ID),
    )
    .unwrap();
}

// A proxy named by a host name on the host's profile, carried in a chain by a
// WireGuard proxy with no tunnel DNS, has no one to resolve its address: the
// route is refused naming the carrier. At an address, or on a proxy name
// profile, it saves.
#[test]
fn a_named_proxy_carried_by_a_wireguard_proxy_with_no_dns_is_refused_naming_the_carrier() {
    let db = Database::open_in_memory().unwrap();
    let carrier = wireguard(&db, "192.0.2.9", &[]);
    let carried = socks(&db);
    let chain = |profile: u32| {
        let mut route = only_through(carrier, profile);
        route.legs[0].path = LegPath::Ladder {
            rungs: vec![Rung::Chain {
                ids: vec![carrier, carried],
            }],
            direct_fallback: false,
        };
        route
    };
    let StateError::Refused(refusal) = db
        .save_proxy_routing_policy(Consumer::Server(1), &chain(0))
        .unwrap_err()
    else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "DNS_PROFILE_NEEDS_TUNNEL_DNS");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "proxies": [carrier], "routes": ["server:1"] })
    );

    let list = plain_list(&db, "Listed", &["192.0.2.53:53"]);
    let name = db
        .save_dns_profile(proxy_name_on(&db, list.id), true)
        .unwrap();
    let mut saved = db
        .list_proxy_profiles()
        .unwrap()
        .into_iter()
        .find(|proxy| proxy.id == carried)
        .unwrap();
    saved.dns_profile_id = name.id;
    db.save_proxy_profile(&saved).unwrap();
    db.save_proxy_routing_policy(Consumer::Server(1), &chain(0))
        .unwrap();

    // Back on the host's profile, at an address, it saves too.
    saved.dns_profile_id = 0;
    saved.host = "192.0.2.80".into();
    saved.revision += 1;
    db.save_proxy_profile(&saved).unwrap();
}

// A read of one kind is System, then the saved profiles of that kind by id;
// a read of every kind is the same profiles in the same order.
#[test]
fn profiles_of_one_kind_are_system_then_that_kind() {
    let db = Database::open_in_memory().unwrap();
    let list = plain_list(&db, "Listed", &["192.0.2.53:53"]);
    let first_name = proxy_name_on(&db, list.id).id;
    let route = weaver_on(&db, "Route", list.id, DnsTrust::AsSent).id;
    let second_name = proxy_name_on(&db, list.id).id;
    let ids = |kind: Option<DnsProfileKind>| {
        db.list_dns_profiles_of(kind)
            .unwrap()
            .into_iter()
            .map(|profile| profile.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids(None),
        vec![SYSTEM_DNS_PROFILE_ID, first_name, route, second_name]
    );
    assert_eq!(
        db.list_dns_profiles().unwrap(),
        db.list_dns_profiles_of(None).unwrap()
    );
    assert_eq!(
        ids(Some(DnsProfileKind::Route)),
        vec![SYSTEM_DNS_PROFILE_ID, route]
    );
    assert_eq!(
        ids(Some(DnsProfileKind::ProxyName)),
        vec![SYSTEM_DNS_PROFILE_ID, first_name, second_name]
    );
}

// A built-in I2P router, enabled and not yet saved.
fn built_in_router(db: &Database) -> ProxyProfile {
    let beneath = socks(db);
    let mut router = db.list_proxy_profiles().unwrap().remove(0);
    router.id = beneath + 1;
    router.name = "router".into();
    router.kind = ProxyKind::I2p;
    router.i2p_mode = crate::proxies::I2pMode::BuiltIn;
    router.host.clear();
    router.port = 0;
    router
}

#[cfg(target_pointer_width = "64")]
#[tokio::test]
async fn the_first_built_in_router_is_enabled_only_as_confirmed() {
    use crate::proxies::{Consumer, I2pFirstEnable, LegPath, Rung, TorrentScope};

    let db = Database::open_in_memory().unwrap();
    let mut router = built_in_router(&db);
    let beneath = router.id - 1;
    assert_eq!(
        refused(db.save_proxy_profile(&router)),
        "I2P_ROUTE_AND_DNS_UNCONFIRMED"
    );
    // One that is off runs nothing, and turning it on is asked all the same.
    router.enabled = false;
    db.save_proxy_profile(&router).unwrap();
    router.enabled = true;
    router.revision += 1;
    assert_eq!(
        refused(db.save_proxy_profile(&router)),
        "I2P_ROUTE_AND_DNS_UNCONFIRMED"
    );
    let confirmed = I2pFirstEnable {
        egress_id: 0,
        proxy_ids: vec![beneath],
        dns_profile_id: 0,
    };
    // A choice that cannot be saved leaves nothing of itself.
    let unknown = I2pFirstEnable {
        dns_profile_id: 77,
        ..confirmed.clone()
    };
    db.save_first_i2p_router(&router, &unknown).unwrap_err();
    assert_eq!(
        refused(db.save_proxy_profile(&router)),
        "I2P_ROUTE_AND_DNS_UNCONFIRMED"
    );
    let stored = |db: &Database| {
        let mut profiles = db.list_proxy_profiles().unwrap();
        profiles.retain(|profile| profile.id == router.id);
        profiles.remove(0)
    };
    assert!(!stored(&db).enabled);
    assert!(db.list_tracker_rules().unwrap().is_empty());

    db.save_first_i2p_router(&router, &confirmed).unwrap();
    assert!(stored(&db).enabled);
    let rules = db.list_tracker_rules().unwrap();
    assert_eq!(rules.len(), 1);
    assert!(rules[0].torrent_route);
    let consumer = Consumer::Torrent(TorrentScope::TrackerRule(rules[0].id));
    let route = db.proxy_routing_policy(consumer).unwrap();
    assert_eq!(route.legs.len(), 1);
    assert_eq!(route.legs[0].egress_id, 0);
    assert_eq!(
        route.legs[0].path,
        LegPath::Ladder {
            rungs: vec![Rung::Chain {
                ids: vec![beneath, router.id]
            }],
            direct_fallback: false,
        }
    );

    // Off and on again asks nothing and moves nothing.
    for enabled in [false, true] {
        router.enabled = enabled;
        router.revision += 1;
        db.save_proxy_profile(&router).unwrap();
    }
    assert_eq!(db.proxy_routing_policy(consumer).unwrap(), route);
}

// The operator's own rule for I2P trackers takes the confirmed route.
#[cfg(target_pointer_width = "64")]
#[tokio::test]
async fn a_first_enable_routes_the_i2p_rule_there_is() {
    use crate::proxies::{Consumer, I2pFirstEnable, TorrentScope};

    let db = Database::open_in_memory().unwrap();
    let router = built_in_router(&db);
    let external = ProxyProfile {
        i2p_mode: crate::proxies::I2pMode::External,
        host: "127.0.0.1".into(),
        port: 7656,
        id: router.id + 1,
        name: "external".into(),
        ..router.clone()
    };
    db.save_proxy_profile(&external).unwrap();
    let rule = db.list_tracker_rules().unwrap().remove(0);
    let consumer = Consumer::Torrent(TorrentScope::TrackerRule(rule.id));
    let confirmed = I2pFirstEnable {
        egress_id: 0,
        proxy_ids: vec![],
        dns_profile_id: 0,
    };
    db.save_first_i2p_router(&router, &confirmed).unwrap();
    assert_eq!(db.list_tracker_rules().unwrap().len(), 1);
    let route = db.proxy_routing_policy(consumer).unwrap();
    assert_eq!(route.legs, confirmed.route(router.id).legs);
}

// A list stores the id of a secret it links and is asked with its value; one
// whose secret does not open is asked for nothing, and says why.
#[test]
fn a_list_is_loaded_with_the_secrets_it_links() {
    use crate::post_processing::secrets::{PostProcessingSecretsQueries, SecretError};

    let db = Database::open_in_memory().unwrap();
    let token = db.create_secret("Token", "k3y").unwrap().id;
    let mut list = plain_list(&db, "Resolvers", &["192.0.2.53:443"]);
    let to = |path: String| ListedWire::Https { path, name: None };
    let linked = format!("/{{secret:{token}}}/dns-query");
    list.servers[0].wire = to(linked.clone());
    db.save_dns_server_list(list.clone(), false).unwrap();
    assert_eq!(
        db.dns_server_list(list.id).unwrap().unwrap().servers[0].wire,
        to(linked)
    );
    let stored = db.load_dns().unwrap();
    assert_eq!(
        stored.lists[&list.id].servers[0].wire,
        to("/k3y/dns-query".into())
    );
    assert!(!format!("{stored:?}").contains("k3y"));
    assert!(matches!(
        db.delete_secret(&token),
        Err(SecretError::InUse(by)) if by.len() == 1 && by[0].name == "Resolvers"
    ));

    let mut gone = list.clone();
    gone.servers[0].wire = to("/{secret:0123456789abcdef0123456789abcdef}".into());
    assert_eq!(
        refused(db.save_dns_server_list(gone, false)),
        "PROXY_DNS_URL_SECRET_UNKNOWN"
    );

    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            Box::pin(async move {
                tx.execute("UPDATE secrets SET value = 'enc:v1:AAAA'", &[])
                    .await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap();
    let stored = db.load_dns().unwrap();
    assert!(stored.lists[&list.id].servers.is_empty());
    assert!(matches!(
        stored.unreadable[&list.id],
        crate::proxies::StoredServersFault::Secret(_)
    ));
}
