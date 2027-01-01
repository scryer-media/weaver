// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::operations::backup::OperationsBackupLogicalInternalQueries;
use crate::operations::backup::OperationsBackupQueries;
use crate::proxies::ProxiesPersistenceQueries;
use crate::proxies::{
    Consumer, Failover, ProxyKind, ProxyRemoval, ProxySecrets, RouteLeg, TorrentScope,
};
use crate::servers::persistence::ServersPersistenceQueries;
use crate::settings::repository::SettingsRepositoryQueries;
use weaver_server_db::persistence::WriteLabel;

// The code of the refusal a write was turned away with. A storage fault has
// none, so a refusal that degrades into one fails here.
fn refused<T: std::fmt::Debug>(result: Result<T, StateError>) -> &'static str {
    match result.unwrap_err() {
        StateError::Refused(refusal) => refusal.code.as_str(),
        other => panic!("not a refusal: {other}"),
    }
}

fn egress() -> EgressInterface {
    EgressInterface {
        id: 0,
        name: "WAN A".into(),
        binding: EgressBinding::SourceAddress {
            address: "192.0.2.1".parse().unwrap(),
        },
        enabled: true,
        download_bps: Some(1_000_000),
        upload_bps: None,
        quota: Default::default(),
    }
}

fn profile(id: u32) -> ProxyProfile {
    ProxyProfile {
        dns_profile_id: 0,
        id,
        name: format!("proxy-{id}"),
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
    }
}

fn pool(db: &Database) -> ProxyPool {
    for id in 1..=3 {
        db.save_proxy_profile(&profile(id)).unwrap();
    }
    db.create_proxy_pool(&ProxyPool {
        id: 0,
        name: "Region".into(),
        kind: ProxyKind::Socks5,
        member_ids: vec![1, 2],
        enabled: true,
    })
    .unwrap()
}

fn insert_route(db: &Database, route: Route) {
    insert_route_for(db, Consumer::Server(1), route);
}

fn insert_route_for(db: &Database, consumer: Consumer, route: Route) {
    insert_route_under(db, consumer.key(), route);
}

fn insert_route_under(db: &Database, key: String, route: Route) {
    let store = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
            let (key, route) = (key.clone(), route.clone());
            Box::pin(async move {
                tx.execute(
                    "INSERT INTO proxy_routes (consumer, policy) VALUES ({}, {})",
                    &[
                        SqlArg::Text(key),
                        SqlArg::Text(weaver_json::to_string(&route).unwrap()),
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap();
}

// A route saved under a key that names no consumer, or names one in other
// words than its own, belongs to none; its policy is read all the same.
#[test]
fn a_route_whose_key_names_no_consumer_is_read_without_an_owner() {
    let db = Database::open_in_memory().unwrap();
    let route = RoutingPolicy::default().route();
    insert_route(&db, route.clone());
    insert_route_under(&db, "gone:1".into(), route.clone());
    insert_route_under(&db, "server:01".into(), route);
    let saved = db.list_proxy_routes().unwrap();
    assert_eq!(
        saved
            .routes
            .iter()
            .map(|(consumer, _)| *consumer)
            .collect::<Vec<_>>(),
        [Consumer::Server(1)]
    );
    assert_eq!(saved.ownerless.len(), 2);
}

#[test]
fn migration_seeds_exactly_one_system_egress_and_backup_accepts_it() {
    let db = Database::open_in_memory().unwrap();
    assert_eq!(
        db.list_egress_interfaces().unwrap(),
        [EgressInterface::system()]
    );
    assert!(db.list_proxy_pools().unwrap().is_empty());
    assert!(db.restore_target_is_pristine().unwrap());
    db.validate_backup_catalog().unwrap();
    assert_eq!(
        refused(db.delete_egress_interface(0)),
        "EGRESS_SYSTEM_UNDELETABLE"
    );
    assert!(
        db.create_egress_interface(&EgressInterface::system())
            .is_err()
    );
    let mut system = EgressInterface::system();
    system.download_bps = Some(5_000_000);
    assert_eq!(db.update_egress_interface(&system).unwrap(), system);
    system.name = "renamed".into();
    assert_eq!(
        refused(db.update_egress_interface(&system)),
        "EGRESS_SYSTEM_IMMUTABLE"
    );
}

// Turning a download limit off keeps it stored, and turning it on again
// with no value of its own brings it back.
#[test]
fn a_download_limit_turned_off_is_kept() {
    let db = Database::open_in_memory().unwrap();
    let mut wan = egress();
    wan.quota.download_bytes = Some(5_000);
    let mut wan = db.create_egress_interface(&wan).unwrap();
    wan.quota.download_bytes = None;
    db.update_egress_interface(&wan).unwrap();
    assert_eq!(
        db.list_egress_interfaces().unwrap()[1].quota.download_bytes,
        None
    );
    let kept: i64 = db
        .run_sql_blocking_read({
            let store = db.datastore();
            async move {
                SqlRuntime::fetch_all(
                    store.read_exec(),
                    "SELECT quota_download_bytes FROM egress_interfaces WHERE id = {}",
                    &[SqlArg::I64(i64::from(wan.id))],
                )
                .await?
                .remove(0)
                .i64("quota_download_bytes")
            }
        })
        .unwrap();
    assert_eq!(kept, 5_000);
}

#[test]
fn egress_and_pool_configuration_round_trips_through_backup() {
    let source = Database::open_in_memory().unwrap();
    let egress = source.create_egress_interface(&egress()).unwrap();
    let pool = pool(&source);
    let archive = source.export_logical_backup().unwrap();
    assert_eq!(archive.tables["egress_interfaces"].rows, 2);
    assert_eq!(archive.tables["proxy_pools"].rows, 1);
    let target = Database::open_in_memory().unwrap();
    target
        .import_logical_backup(
            &archive.staging.path().join("tables"),
            &archive.tables,
            archive.schema_version,
        )
        .unwrap();
    assert_eq!(
        target.list_egress_interfaces().unwrap(),
        [EgressInterface::system(), egress]
    );
    let restored = target.list_proxy_pools().unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].member_ids, pool.member_ids);
    assert!(!target.restore_target_is_pristine().unwrap());
}

#[test]
fn referenced_resources_cannot_be_deleted_and_pool_edits_validate_existing_ladders() {
    let db = Database::open_in_memory().unwrap();
    let egress = db.create_egress_interface(&egress()).unwrap();
    let mut pool = pool(&db);
    insert_route(
        &db,
        Route {
            legs: vec![RouteLeg {
                egress_id: egress.id,
                weight: 100,
                path: LegPath::Ladder {
                    rungs: vec![Rung::Pool { id: pool.id }, Rung::Proxy { id: 3 }],
                    direct_fallback: false,
                },
            }],
            failover: Failover::Redistribute,
        },
    );
    assert_eq!(
        refused(db.delete_egress_interface(egress.id)),
        "EGRESS_IN_USE"
    );
    assert_eq!(refused(db.delete_proxy_pool(pool.id)), "POOL_IN_USE");
    assert_eq!(refused(db.delete_proxy_profile(1)), "PROXY_IN_POOL");
    assert_eq!(refused(db.delete_proxy_profile(3)), "PROXY_IN_USE");
    pool.member_ids = vec![1, 3];
    assert_eq!(
        refused(db.update_proxy_pool(&pool)),
        "POOL_EDIT_REPEATS_PROXY"
    );
    assert_eq!(db.list_proxy_pools().unwrap()[0].member_ids, [1, 2]);
    let mut changed = profile(1);
    changed.kind = ProxyKind::HttpConnect;
    changed.revision += 1;
    assert_eq!(
        refused(db.save_proxy_profile(&changed)),
        "PROXY_KIND_LOCKED_BY_POOL"
    );
}

#[test]
fn a_pool_saves_with_any_member_count_but_a_route_needs_a_member() {
    let db = Database::open_in_memory().unwrap();
    db.save_proxy_profile(&profile(1)).unwrap();
    let mut pool = db
        .create_proxy_pool(&ProxyPool {
            id: 0,
            name: "Region".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![],
            enabled: true,
        })
        .unwrap();
    assert!(pool.member_ids.is_empty());
    let consumer = crate::proxies::Consumer::Server(1);
    let pooled = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Pool { id: pool.id }],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    };
    assert_eq!(
        refused(db.save_proxy_routing_policy(consumer, &pooled)),
        "ROUTE_POOL_EMPTY"
    );
    assert!(db.list_proxy_routes().unwrap().is_empty());

    pool.member_ids = vec![1];
    assert_eq!(db.update_proxy_pool(&pool).unwrap().member_ids, [1]);
    db.save_proxy_routing_policy(consumer, &pooled).unwrap();

    // The route keeps the pool's last member: not by emptying the pool, by
    // deleting the proxy, or by changing its kind.
    pool.member_ids.clear();
    assert_eq!(refused(db.update_proxy_pool(&pool)), "POOL_IN_USE_EMPTY");
    assert_eq!(refused(db.delete_proxy_profile(1)), "PROXY_IN_POOL");
    let mut retyped = profile(1);
    retyped.kind = ProxyKind::HttpConnect;
    retyped.revision += 1;
    assert_eq!(
        refused(db.save_proxy_profile(&retyped)),
        "PROXY_KIND_LOCKED_BY_POOL"
    );
    assert_eq!(db.list_proxy_pools().unwrap()[0].member_ids, [1]);

    // Once no route uses it, the pool empties again.
    db.save_proxy_routing_policy(
        consumer,
        &RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: 0,
                weight: 100,
                path: LegPath::Direct,
            }],
            ..Default::default()
        },
    )
    .unwrap();
    assert!(db.update_proxy_pool(&pool).unwrap().member_ids.is_empty());
}

// The sentence a write was turned away with.
fn refused_message<T: std::fmt::Debug>(result: Result<T, StateError>) -> String {
    match result.unwrap_err() {
        StateError::Refused(refusal) => refusal.message,
        other => panic!("not a refusal: {other}"),
    }
}

// A refused delete names the route that holds the item, whoever owns it.
#[test]
fn a_refused_delete_names_what_holds_the_item() {
    let one_rung = |egress_id: u32, rung: Rung| Route {
        legs: vec![RouteLeg {
            egress_id,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![rung],
                direct_fallback: false,
            },
        }],
        failover: Failover::Redistribute,
    };
    for (holder, named) in [
        (Consumer::Server(7), "server 7"),
        (Consumer::Rss(8), "RSS feed 8"),
        (Consumer::Outbound, "the default outbound route"),
        (Consumer::SignIn, "the sign-in provider route"),
        (Consumer::Share(9), "SMB share 9"),
        (Consumer::ShareDiscovery, "the SMB server search route"),
        (
            Consumer::Torrent(TorrentScope::Default),
            "the default torrent route",
        ),
        (
            Consumer::Torrent(TorrentScope::Category(5)),
            "the torrent route of category 5",
        ),
        (
            Consumer::Torrent(TorrentScope::TrackerRule(6)),
            "the torrent route of tracker rule 6",
        ),
    ] {
        // A proxy the route names.
        let db = Database::open_in_memory().unwrap();
        db.save_proxy_profile(&profile(1)).unwrap();
        let egress = db.create_egress_interface(&egress()).unwrap();
        insert_route_for(&db, holder, one_rung(egress.id, Rung::Proxy { id: 1 }));
        assert_eq!(
            refused_message(db.delete_proxy_profile(1)),
            format!("proxy is used by {named}; replace it there or take it out first")
        );
        assert_eq!(
            refused_message(db.delete_egress_interface(egress.id)),
            format!("egress is used by {named}")
        );

        // A pool the route names, and the proxy inside it.
        let db = Database::open_in_memory().unwrap();
        let mut pool = pool(&db);
        insert_route_for(&db, holder, one_rung(0, Rung::Pool { id: pool.id }));
        assert_eq!(
            refused_message(db.delete_proxy_pool(pool.id)),
            format!("pool is used by {named}")
        );
        assert_eq!(
            refused_message(db.delete_proxy_profile(1)),
            format!(
                "proxy is used by pool {}, {named}; replace it there or take it out first",
                pool.id
            )
        );
        pool.member_ids.clear();
        assert_eq!(
            refused_message(db.update_proxy_pool(&pool)),
            format!("pool is used by {named} and needs at least one member")
        );
    }
}

#[test]
fn proxy_references_in_later_legs_and_chain_hops_are_protected() {
    let db = Database::open_in_memory().unwrap();
    for id in 1..=2 {
        db.save_proxy_profile(&profile(id)).unwrap();
    }
    insert_route(
        &db,
        Route {
            legs: vec![
                RouteLeg {
                    egress_id: 0,
                    weight: 50,
                    path: LegPath::Direct,
                },
                RouteLeg {
                    egress_id: 0,
                    weight: 50,
                    path: LegPath::Ladder {
                        rungs: vec![Rung::Chain { ids: vec![1, 2] }],
                        direct_fallback: false,
                    },
                },
            ],
            failover: Failover::Redistribute,
        },
    );
    for id in 1..=2 {
        assert_eq!(refused(db.delete_proxy_profile(id)), "PROXY_IN_USE");
    }
}

fn ladder(rungs: Vec<Rung>, direct_fallback: bool) -> RoutingPolicy {
    RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs,
                direct_fallback,
            },
        }],
        failover: Failover::Hold,
        ..Default::default()
    }
}

fn stored_legs(db: &Database, consumer: Consumer) -> Vec<RouteLeg> {
    db.proxy_routing_policy(consumer).unwrap().legs
}

fn proxy_ids(db: &Database) -> Vec<u32> {
    let profiles = db.list_proxy_profiles().unwrap();
    profiles.iter().map(|profile| profile.id).collect()
}

const TORRENTS: Consumer = Consumer::Torrent(TorrentScope::Default);

// Proxies 1 to 5; 1 on two routes of its own, in a chain, and in a pool a
// route uses, and 5 on a route that has nothing to do with it.
fn proxy_in_use_everywhere() -> (Database, ProxyPool) {
    let db = Database::open_in_memory().unwrap();
    let pool = pool(&db);
    for id in 4..=5 {
        db.save_proxy_profile(&profile(id)).unwrap();
    }
    let proxy = |id| Rung::Proxy { id };
    for (consumer, policy) in [
        (Consumer::Outbound, ladder(vec![proxy(1)], true)),
        (TORRENTS, ladder(vec![proxy(1), proxy(4)], false)),
        (
            Consumer::Rss(1),
            ladder(vec![Rung::Chain { ids: vec![3, 1] }, proxy(5)], false),
        ),
        (
            Consumer::Rss(2),
            ladder(vec![Rung::Pool { id: pool.id }], false),
        ),
        (Consumer::Rss(3), ladder(vec![proxy(5)], false)),
    ] {
        db.save_proxy_routing_policy(consumer, &policy).unwrap();
    }
    (db, pool)
}

// A refused delete names everything that uses the proxy, not the first of it,
// and a route that reaches it only through a pool.
#[test]
fn a_refused_proxy_delete_names_every_pool_and_route() {
    let (db, pool) = proxy_in_use_everywhere();
    let StateError::Refused(refusal) = db.delete_proxy_profile(1).unwrap_err() else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "PROXY_IN_POOL");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({
            "poolId": pool.id,
            "pools": [pool.id],
            "routes": ["outbound", "rss:1", "rss:2", "torrent:default"],
        })
    );
}

// A deleted proxy's replacement takes its place wherever it was, and nothing
// else about a route changes: not whether it may go direct, not its failover,
// not the DNS profile its names follow.
#[test]
fn a_deleted_proxy_is_replaced_wherever_it_was_used() {
    let (db, pool) = proxy_in_use_everywhere();
    let untouched = db.proxy_routing_policy(Consumer::Rss(3)).unwrap();
    let mut names = db.proxy_routing_policy(Consumer::Outbound).unwrap();
    assert_eq!(names.dns_profile_id, Some(0));

    db.remove_proxy_profile(1, ProxyRemoval::Replaced(4))
        .unwrap();

    assert_eq!(proxy_ids(&db), [2, 3, 4, 5]);
    assert_eq!(db.list_proxy_pools().unwrap()[0].member_ids, [4, 2]);
    names.proxy_ids = vec![4];
    names.legs = ladder(vec![Rung::Proxy { id: 4 }], true).legs;
    assert_eq!(db.proxy_routing_policy(Consumer::Outbound).unwrap(), names);
    // On the ladder already, it is not listed twice.
    let torrents = db.proxy_routing_policy(TORRENTS).unwrap();
    assert_eq!(
        torrents.legs,
        ladder(vec![Rung::Proxy { id: 4 }], false).legs
    );
    assert_eq!(torrents.failover, Failover::Hold);
    assert!(!torrents.allow_direct);
    assert_eq!(
        stored_legs(&db, Consumer::Rss(1)),
        ladder(
            vec![Rung::Chain { ids: vec![3, 4] }, Rung::Proxy { id: 5 }],
            false
        )
        .legs
    );
    let pooled = db.proxy_routing_policy(Consumer::Rss(2)).unwrap();
    assert_eq!(
        pooled.legs,
        ladder(vec![Rung::Pool { id: pool.id }], false).legs
    );
    assert_eq!(pooled.proxy_ids, [4, 2]);
    assert_eq!(
        db.proxy_routing_policy(Consumer::Rss(3)).unwrap(),
        untouched
    );
}

// A replacement the routes or the pools would refuse in a save is refused
// here as well, and the proxy stays with everything that used it.
#[test]
fn a_replacement_that_cannot_take_the_place_changes_nothing() {
    let (db, _) = proxy_in_use_everywhere();
    let mut other_kind = profile(6);
    other_kind.kind = ProxyKind::HttpConnect;
    db.save_proxy_profile(&other_kind).unwrap();
    let routes = || {
        let mut routes = db.list_proxy_routes().unwrap().routes;
        routes.sort_by_key(|(consumer, _)| consumer.key());
        routes
    };
    let before = routes();
    for (with, code) in [
        (1, "PROXY_NOT_FOUND"),
        (99, "PROXY_NOT_FOUND"),
        // A hop of the same chain.
        (3, "ROUTE_PROXY_REPEATED"),
        (6, "POOL_MEMBER_KIND_MISMATCH"),
    ] {
        let refusal = db.remove_proxy_profile(1, ProxyRemoval::Replaced(with));
        assert_eq!(refused(refusal), code, "replaced by {with}");
        assert_eq!(routes(), before);
        assert_eq!(db.list_proxy_pools().unwrap()[0].member_ids, [1, 2]);
        assert_eq!(proxy_ids(&db), [1, 2, 3, 4, 5, 6]);
    }
}

// Taking a proxy out never leaves a route without one, one that may go direct
// included, and refuses the whole delete naming each route it would.
#[test]
fn a_proxy_is_taken_out_only_where_another_stays() {
    let (db, mut pool) = proxy_in_use_everywhere();
    pool.member_ids = vec![1];
    db.update_proxy_pool(&pool).unwrap();
    let StateError::Refused(refusal) = db
        .remove_proxy_profile(1, ProxyRemoval::TakenOut)
        .unwrap_err()
    else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "PROXY_LAST_ON_ROUTE");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "routes": ["outbound", "rss:2"] })
    );
    assert_eq!(proxy_ids(&db), [1, 2, 3, 4, 5]);
    assert_eq!(stored_legs(&db, TORRENTS).len(), 1);

    // With another proxy on each, it goes from all of them. A chain it was a
    // hop of goes whole.
    pool.member_ids = vec![1, 2];
    db.update_proxy_pool(&pool).unwrap();
    let both = vec![Rung::Proxy { id: 1 }, Rung::Proxy { id: 5 }];
    db.save_proxy_routing_policy(Consumer::Outbound, &ladder(both, true))
        .unwrap();
    db.remove_proxy_profile(1, ProxyRemoval::TakenOut).unwrap();
    assert_eq!(proxy_ids(&db), [2, 3, 4, 5]);
    assert_eq!(db.list_proxy_pools().unwrap()[0].member_ids, [2]);
    for (consumer, left, direct) in [
        (Consumer::Outbound, 5, true),
        (TORRENTS, 4, false),
        (Consumer::Rss(1), 5, false),
    ] {
        assert_eq!(
            stored_legs(&db, consumer),
            ladder(vec![Rung::Proxy { id: left }], direct).legs
        );
    }

    // A pool no route uses may be left empty.
    db.save_proxy_routing_policy(
        Consumer::Rss(2),
        &ladder(vec![Rung::Proxy { id: 3 }], false),
    )
    .unwrap();
    db.remove_proxy_profile(2, ProxyRemoval::TakenOut).unwrap();
    assert!(db.list_proxy_pools().unwrap()[0].member_ids.is_empty());
}

// A pool left with no proxy comes off every ladder that has another rung, and
// stays saved with no member. A ladder that has only the pool refuses it.
#[test]
fn a_pool_left_empty_comes_off_the_ladders_that_have_another_rung() {
    let (db, mut pool) = proxy_in_use_everywhere();
    pool.member_ids = vec![1];
    db.update_proxy_pool(&pool).unwrap();
    let pooled = Rung::Pool { id: pool.id };
    db.save_proxy_routing_policy(
        Consumer::Outbound,
        &ladder(vec![pooled.clone(), Rung::Proxy { id: 5 }], false),
    )
    .unwrap();

    let StateError::Refused(refusal) = db
        .remove_proxy_profile(1, ProxyRemoval::TakenOut)
        .unwrap_err()
    else {
        panic!("not a refusal");
    };
    assert_eq!(refusal.code.as_str(), "PROXY_LAST_ON_ROUTE");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "routes": ["rss:2"] })
    );

    db.save_proxy_routing_policy(
        Consumer::Rss(2),
        &ladder(vec![Rung::Proxy { id: 3 }, pooled], false),
    )
    .unwrap();
    db.remove_proxy_profile(1, ProxyRemoval::TakenOut).unwrap();
    for (consumer, left) in [(Consumer::Outbound, 5), (Consumer::Rss(2), 3)] {
        let route = db.proxy_routing_policy(consumer).unwrap();
        assert_eq!(
            route.legs,
            ladder(vec![Rung::Proxy { id: left }], false).legs
        );
        assert_eq!(route.proxy_ids, [left]);
    }
    let pools = db.list_proxy_pools().unwrap();
    assert_eq!(pools[0].id, pool.id);
    assert!(pools[0].member_ids.is_empty());
}

#[test]
fn unused_resources_can_be_updated_and_deleted_without_affecting_system() {
    let db = Database::open_in_memory().unwrap();
    let mut egress = db.create_egress_interface(&egress()).unwrap();
    egress.enabled = false;
    assert!(!db.update_egress_interface(&egress).unwrap().enabled);
    let pool = pool(&db);
    db.delete_proxy_pool(pool.id).unwrap();
    db.delete_proxy_profile(1).unwrap();
    db.delete_egress_interface(egress.id).unwrap();
    assert_eq!(
        db.list_egress_interfaces().unwrap(),
        [EgressInterface::system()]
    );
}

#[tokio::test]
async fn restored_missing_egress_stays_down_until_explicitly_repaired() {
    let source = Database::open_in_memory().unwrap();
    source
        .insert_server(&crate::servers::ServerConfig {
            id: 1,
            host: "news.fixture.invalid".into(),
            port: 119,
            tls: false,
            username: None,
            password: None,
            connections: 10,
            active: false,
            supports_pipelining: false,
            pipelining_depth: None,
            tls_name_mismatch_certificate_der: None,
            posting_allowed: false,
            priority: 0,
            backfill: false,
            retention_days: 0,
            max_download_speed: 0,
            download_quota: Default::default(),
            tls_ca_cert: None,
        })
        .unwrap();
    insert_route(
        &source,
        Route {
            legs: vec![RouteLeg {
                egress_id: 91,
                weight: 100,
                path: LegPath::Direct,
            }],
            failover: Failover::Redistribute,
        },
    );
    let archive = source.export_logical_backup().unwrap();
    let target = Database::open_in_memory().unwrap();
    target
        .import_logical_backup(
            &archive.staging.path().join("tables"),
            &archive.tables,
            archive.schema_version,
        )
        .unwrap();
    let runtime =
        crate::proxies::ProxyRuntime::new(target.clone(), tokio::runtime::Handle::current())
            .unwrap();
    let route = runtime
        .network
        .route(
            crate::proxies::Consumer::Server(1),
            10,
            std::time::Duration::from_secs(1),
        )
        .unwrap();
    for _ in 0..2 {
        {
            let legs = route.legs.read().unwrap();
            assert_eq!(legs[0].definition.egress_id, 91);
            assert!(legs[0].warning.as_ref().unwrap().to_string().contains("91"));
            assert_eq!(route.weighted.allocations()[0].target, 0);
            assert!(matches!(
                route.weighted.allocations()[0].health,
                crate::proxies::LegHealthState::Down(_)
            ));
        }
        runtime.reload().await.unwrap();
    }
    // Unrelated resource edits remain possible while the restored reference awaits repair.
    target.save_proxy_profile(&profile(7)).unwrap();
    let policy = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Direct,
        }],
        ..Default::default()
    };
    target
        .save_proxy_routing_policy(crate::proxies::Consumer::Server(1), &policy)
        .unwrap();
    runtime.reload().await.unwrap();
    assert!(route.legs.read().unwrap()[0].warning.is_none());
    runtime.stop_all().await;
}

#[test]
fn logical_backup_before_egress_catalog_restores_system_defaults() {
    let source = Database::open_in_memory().unwrap();
    source.save_proxy_profile(&profile(7)).unwrap();
    let mut archive = source.export_logical_backup().unwrap();
    for table in ["egress_interfaces", "proxy_pools"] {
        archive.tables.remove(table);
    }
    let mut target = Database::open_in_memory().unwrap();
    target.set_encryption_key(source.encryption_key().unwrap().clone());
    assert!(
        target
            .import_logical_backup(
                &archive.staging.path().join("tables"),
                &archive.tables,
                archive.schema_version
            )
            .is_err()
    );
    target
        .import_logical_backup(&archive.staging.path().join("tables"), &archive.tables, 50)
        .unwrap();
    assert_eq!(
        target.list_egress_interfaces().unwrap(),
        [EgressInterface::system()]
    );
    assert!(target.list_proxy_pools().unwrap().is_empty());
    assert_eq!(target.list_proxy_profiles().unwrap().len(), 1);
}

// Remove a row the way a restore of an older backup or a hand edit does:
// behind the store's reference checks.
fn delete_row_behind_the_store(db: &Database, sql: &'static str, id: u32) {
    let store = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
            Box::pin(async move {
                tx.execute(sql, &[SqlArg::I64(i64::from(id))]).await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap();
}

#[test]
fn an_egress_id_a_route_still_names_is_not_reused_after_its_row_vanishes() {
    let db = Database::open_in_memory().unwrap();
    let kept = db.create_egress_interface(&egress()).unwrap();
    let doomed = db.create_egress_interface(&egress()).unwrap();
    assert_eq!((kept.id, doomed.id), (1, 2));
    insert_route(
        &db,
        Route {
            legs: vec![
                RouteLeg {
                    egress_id: kept.id,
                    weight: 50,
                    path: LegPath::Direct,
                },
                RouteLeg {
                    egress_id: doomed.id,
                    weight: 50,
                    path: LegPath::Direct,
                },
            ],
            failover: Failover::Hold,
        },
    );
    delete_row_behind_the_store(
        &db,
        "DELETE FROM egress_interfaces WHERE id = {}",
        doomed.id,
    );

    // The vanished row held the highest id and the route still names it, so
    // the next egress must not take it over and rebind that leg.
    let next = db.create_egress_interface(&egress()).unwrap();
    assert_eq!(next.id, doomed.id + 1);
    assert_eq!(
        db.list_egress_interfaces()
            .unwrap()
            .iter()
            .map(|egress| egress.id)
            .collect::<Vec<_>>(),
        [0, kept.id, next.id]
    );
}

#[test]
fn a_route_may_stack_wireguard_only_on_wireguard() {
    use base64::Engine;
    let key = |seed: u8| base64::engine::general_purpose::STANDARD.encode([seed; 32]);
    let db = Database::open_in_memory().unwrap();
    db.save_proxy_profile(&profile(1)).unwrap();
    for id in 2..=3 {
        db.save_proxy_profile(&ProxyProfile {
            kind: ProxyKind::WireGuard,
            host: "wg.example".into(),
            port: 51820,
            // Its tunnel's servers find the address of the hop it carries.
            dns_servers: vec!["10.63.0.1".parse().unwrap()],
            tunnel_addresses: vec!["10.63.0.2/32".into()],
            peer_public_key: Some(key(id as u8 + 10)),
            secrets: ProxySecrets {
                private_key: Some(key(id as u8)),
                ..Default::default()
            },
            ..profile(id)
        })
        .unwrap();
    }
    let chain = |ids: Vec<u32>| RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Chain { ids }],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    };
    let server = crate::proxies::Consumer::Server(1);
    db.save_proxy_routing_policy(server, &chain(vec![2, 3, 1]))
        .unwrap();
    for path in [vec![1, 2], vec![2, 1, 3]] {
        assert_eq!(
            refused(db.save_proxy_routing_policy(server, &chain(path.clone()))),
            "ROUTE_CHAIN_TRANSPORT",
            "{path:?}"
        );
    }
    // Turning the hop beneath into a stream proxy would strand the
    // WireGuard hop above it, so the edit is refused.
    let mut changed = db
        .list_proxy_profiles()
        .unwrap()
        .into_iter()
        .find(|p| p.id == 2)
        .unwrap();
    changed.kind = ProxyKind::Socks5;
    changed.dns_servers.clear();
    changed.revision += 1;
    assert_eq!(
        refused(db.save_proxy_profile(&changed)),
        "ROUTE_CHAIN_TRANSPORT"
    );
}

#[test]
fn a_wireguard_proxy_is_saved_on_only_one_path_per_egress() {
    use base64::Engine;
    let key = |seed: u8| base64::engine::general_purpose::STANDARD.encode([seed; 32]);
    let db = Database::open_in_memory().unwrap();
    for id in 2..=3 {
        db.save_proxy_profile(&ProxyProfile {
            kind: ProxyKind::WireGuard,
            host: "wg.example".into(),
            port: 51820,
            // Its tunnel's servers find the address of the hop it carries.
            dns_servers: vec!["10.63.0.1".parse().unwrap()],
            tunnel_addresses: vec!["10.63.0.2/32".into()],
            peer_public_key: Some(key(id as u8 + 10)),
            secrets: ProxySecrets {
                private_key: Some(key(id as u8)),
                ..Default::default()
            },
            ..profile(id)
        })
        .unwrap();
    }
    let ladder = |rung: Rung| RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![rung],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    };
    let first = crate::proxies::Consumer::Server(1);
    let second = crate::proxies::Consumer::Server(2);
    db.save_proxy_routing_policy(first, &ladder(Rung::Chain { ids: vec![2, 3] }))
        .unwrap();
    // The chain's lower hop used directly is the same session.
    db.save_proxy_routing_policy(second, &ladder(Rung::Proxy { id: 2 }))
        .unwrap();
    // Its upper hop used directly as well would be a second session to the
    // same server under the same key.
    let error = db
        .save_proxy_routing_policy(second, &ladder(Rung::Proxy { id: 3 }))
        .unwrap_err();
    // The sentence stands alone: nothing in it reads as a storage fault.
    assert!(
        error
            .to_string()
            .starts_with("WireGuard proxy 3 is used on egress 0 by two different paths"),
        "{error}"
    );
    let refusal = error.refusal().expect("a refusal").clone();
    assert_eq!(refusal.code.as_str(), "WIREGUARD_PROXY_PATH_CONFLICT");
    assert_eq!(
        weaver_json::Value::Object(refusal.params),
        weaver_json::json!({ "proxyId": 3, "egressId": 0, "paths": [[2, 3], [3]] })
    );
}

// A torrent route is one leg of at most eight exits: a second leg, or more
// rungs and direct fallback than eight, is refused; a direct leg on any
// egress, a proxy, a chain, a pool, whose torrents each stay on one member,
// a ladder of them and a fall back to the egress is saved, up to eight
// exits. A server takes any of them.
#[test]
fn a_torrent_route_is_one_leg_of_at_most_eight_exits() {
    let db = Database::open_in_memory().unwrap();
    let pool = pool(&db);
    for id in 4..=8 {
        db.save_proxy_profile(&profile(id)).unwrap();
    }
    let interface = db
        .create_egress_interface(&EgressInterface {
            name: "tun".into(),
            binding: EgressBinding::Interface { name: "lo0".into() },
            ..egress()
        })
        .unwrap();
    let source = db.create_egress_interface(&egress()).unwrap();
    let leg = |egress_id: u32, path: LegPath| RouteLeg {
        egress_id,
        weight: 100,
        path,
    };
    let ladder = |rungs: Vec<Rung>, direct_fallback| LegPath::Ladder {
        rungs,
        direct_fallback,
    };
    let policy = |legs: Vec<RouteLeg>| RoutingPolicy {
        legs,
        failover: Failover::Hold,
        ..Default::default()
    };
    let proxy = |id| ladder(vec![Rung::Proxy { id }], false);
    let proxies = |count: u32| (1..=count).map(|id| Rung::Proxy { id }).collect::<Vec<_>>();
    let refusals = [
        (
            policy(vec![
                RouteLeg {
                    weight: 50,
                    ..leg(0, proxy(1))
                },
                RouteLeg {
                    weight: 50,
                    ..leg(0, proxy(3))
                },
            ]),
            "TORRENT_ROUTE_LEGS",
        ),
        (
            policy(vec![leg(0, ladder(proxies(8), true))]),
            "TORRENT_ROUTE_EXITS",
        ),
    ];
    // Each legacy shape first: it may not replace a route saved with legs.
    let saved = [
        RoutingPolicy {
            proxy_ids: vec![3],
            allow_direct: false,
            ..Default::default()
        },
        // A legacy route that may go direct falls back to the egress.
        RoutingPolicy {
            proxy_ids: vec![3],
            allow_direct: true,
            ..Default::default()
        },
        policy(vec![leg(0, LegPath::Direct)]),
        policy(vec![leg(interface.id, LegPath::Direct)]),
        policy(vec![leg(source.id, LegPath::Direct)]),
        policy(vec![leg(0, proxy(1))]),
        policy(vec![leg(
            0,
            ladder(vec![Rung::Chain { ids: vec![1, 3] }], false),
        )]),
        policy(vec![leg(
            0,
            ladder(vec![Rung::Pool { id: pool.id }], false),
        )]),
        policy(vec![leg(0, ladder(vec![Rung::Proxy { id: 1 }], true))]),
        policy(vec![leg(0, ladder(proxies(2), false))]),
        policy(vec![leg(0, ladder(proxies(2), true))]),
        policy(vec![leg(
            0,
            ladder(
                vec![
                    Rung::Pool { id: pool.id },
                    Rung::Chain { ids: vec![4, 5] },
                    Rung::Proxy { id: 3 },
                ],
                true,
            ),
        )]),
        policy(vec![leg(0, ladder(proxies(8), false))]),
        policy(vec![leg(0, ladder(proxies(7), true))]),
    ];
    for consumer in [
        Consumer::Torrent(TorrentScope::Default),
        Consumer::Torrent(TorrentScope::Category(4)),
    ] {
        for (policy, code) in &refusals {
            assert_eq!(
                refused(db.save_proxy_routing_policy(consumer, policy)),
                *code,
                "{policy:?}"
            );
        }
        for policy in &saved {
            db.save_proxy_routing_policy(consumer, policy).unwrap();
            assert_eq!(
                db.proxy_routing_policy(consumer)
                    .unwrap()
                    .route()
                    .legs
                    .len(),
                1
            );
        }
    }
    for (policy, _) in &refusals {
        db.save_proxy_routing_policy(Consumer::Server(1), policy)
            .unwrap();
    }
}

#[test]
fn torrent_consumers_have_their_own_keys() {
    assert_eq!(
        Consumer::Torrent(TorrentScope::Default).key(),
        "torrent:default"
    );
    assert_eq!(
        Consumer::Torrent(TorrentScope::Category(12)).key(),
        "torrent:category:12"
    );
    assert_eq!(
        Consumer::Torrent(TorrentScope::TrackerRule(5)).key(),
        "torrent:tracker:5"
    );
}

// A tracker rule that routes its torrents itself is a consumer, named by its
// host pattern and holding one connection; a rule that does not is none.
#[test]
fn a_tracker_rule_with_its_own_route_is_a_consumer() {
    use crate::settings::model::TrackerRule;

    let db = Database::open_in_memory().unwrap();
    let rule = |host_pattern: &str, torrent_route| TrackerRule {
        transports: Default::default(),
        archive_passwords: Default::default(),
        bound: None,
        id: 0,
        name: host_pattern.into(),
        host_patterns: vec![host_pattern.into()],
        seeding: None,
        never_pause: false,
        unpack: None,
        client: None,
        torrent_route,
        dht: None,
        webrtc: None,
        pex: None,
        lsd: None,
        encryption: None,
        upload_cap: Default::default(),
        forced: false,
        ssl: None,
    };
    let routed = db
        .insert_tracker_rule(&rule("*.routed.test", true), 1)
        .unwrap();
    db.insert_tracker_rule(&rule("plain.test", false), 2)
        .unwrap();

    let torrents: Vec<_> = crate::proxies::ProxyRuntime::consumer_labels(&db)
        .unwrap()
        .into_iter()
        .filter(|(consumer, _, _)| matches!(consumer, Consumer::Torrent(_)))
        .collect();
    assert_eq!(
        torrents,
        [
            (
                Consumer::Torrent(TorrentScope::Default),
                "Default torrent".to_owned(),
                1
            ),
            (
                Consumer::Torrent(TorrentScope::TrackerRule(routed.id)),
                "*.routed.test".to_owned(),
                1
            ),
        ]
    );
}

fn i2p_profile(id: u32) -> ProxyProfile {
    ProxyProfile {
        name: format!("router-{id}"),
        kind: ProxyKind::I2p,
        host: "127.0.0.1".into(),
        port: crate::proxies::DEFAULT_I2P_SAM_PORT,
        i2p: Some(crate::proxies::I2pTunnels {
            inbound_quantity: 4,
            outbound_quantity: 2,
            inbound_length: 1,
            outbound_length: 2,
            inbound_length_variance: -1,
            outbound_length_variance: 1,
        }),
        ..profile(id)
    }
}

// An I2P proxy's tunnels are stored, read back and carried by a backup as
// saved.
#[test]
fn an_i2p_proxy_round_trips_through_storage_and_backup() {
    let source = Database::open_in_memory().unwrap();
    let saved = i2p_profile(1);
    source.save_proxy_profile(&saved).unwrap();
    let [stored] = source.list_proxy_profiles().unwrap().try_into().unwrap();
    assert_eq!(stored.kind, ProxyKind::I2p);
    assert_eq!(stored.i2p, saved.i2p);
    assert_eq!((stored.host.as_str(), stored.port), ("127.0.0.1", 7656));

    let archive = source.export_logical_backup().unwrap();
    for name in [
        "i2p_router_settings",
        "i2p_first_enable",
        "i2p_bootstrap_source",
        "i2p_bootstrap_file",
        "i2p_bootstrap_signer",
        "i2p_name",
        "i2p_list_settings",
        "i2p_browsing_settings",
        "i2p_site_favorites",
        "i2p_site_scripts",
    ] {
        assert!(archive.tables.contains_key(name), "{name}");
    }
    for name in [
        "i2p_router",
        "i2p_router_info",
        "i2p_router_history",
        "i2p_signed_list",
        "i2p_address_book",
        "i2p_address_book_release",
        "i2p_site_icons",
    ] {
        assert!(!archive.tables.contains_key(name), "{name}");
    }
    let mut target = Database::open_in_memory().unwrap();
    target.set_encryption_key(source.encryption_key().unwrap().clone());
    target
        .import_logical_backup(
            &archive.staging.path().join("tables"),
            &archive.tables,
            archive.schema_version,
        )
        .unwrap();
    let [restored] = target.list_proxy_profiles().unwrap().try_into().unwrap();
    assert_eq!(restored.kind, ProxyKind::I2p);
    assert_eq!(restored.i2p, saved.i2p);
}

// A backup keeps whose each I2P name is, so a list accepted after a restore
// still leaves the operator's edits and removals alone.
#[test]
fn a_backup_keeps_which_i2p_names_are_the_operators() {
    use weaver_server_db::persistence::i2p::{Bootstrap, Name, NameOrigin, SqlRouterStore};
    let named = |name: &str, first: u8| {
        let mut address = vec![first; 391];
        address[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
        Name {
            name: name.into(),
            address,
        }
    };
    let list = Bootstrap::default();
    let entries = [
        named("listed.i2p", 1),
        named("edited.i2p", 1),
        named("removed.i2p", 1),
    ];
    let run = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let source = Database::open_in_memory().unwrap();
    let store =
        |db: &Database| SqlRouterStore::new(db.datastore(), db.encryption_key().unwrap()).unwrap();
    run.block_on(async {
        let s = store(&source);
        let listed = entries.iter().map(|e| e.clone().check().unwrap());
        s.replace_own_list(&list, listed.collect(), None)
            .await
            .unwrap();
        s.set_name(named("edited.i2p", 2).check().unwrap())
            .await
            .unwrap();
        s.remove_name("removed.i2p", None).await.unwrap();
        s.set_name(named("mine.i2p", 2).check().unwrap())
            .await
            .unwrap();
    });

    let archive = source.export_logical_backup().unwrap();
    let mut target = Database::open_in_memory().unwrap();
    target.set_encryption_key(source.encryption_key().unwrap().clone());
    target
        .import_logical_backup(
            &archive.staging.path().join("tables"),
            &archive.tables,
            archive.schema_version,
        )
        .unwrap();
    run.block_on(async {
        let s = store(&target);
        let targets = s.name_targets(None, 8).await.unwrap().rows;
        let origins: Vec<_> = targets
            .iter()
            .map(|(target, origin)| (target.name.as_str(), *origin))
            .collect();
        assert_eq!(
            origins,
            [
                ("edited.i2p", NameOrigin::Edited),
                ("listed.i2p", NameOrigin::Listed),
                ("mine.i2p", NameOrigin::Operator),
                ("removed.i2p", NameOrigin::Removed),
            ]
        );
        let names: Vec<_> = s.names(None, 8).await.unwrap().rows;
        let shown: Vec<_> = names.iter().map(|n| n.name.as_str()).collect();
        assert_eq!(shown, ["edited.i2p", "listed.i2p", "mine.i2p"]);
        assert_eq!(names[0].address, named("edited.i2p", 2).address);
    });
}

// A save of a route that reaches an I2P proxy is refused for every consumer
// but a torrent, a feed and the search one, and so is a pool edit that brings
// one into such a route; an I2P proxy above another hop ends the chain.
#[test]
fn only_a_torrent_feed_or_search_route_is_saved_over_an_i2p_proxy() {
    let db = Database::open_in_memory().unwrap();
    db.save_proxy_profile(&profile(1)).unwrap();
    db.save_proxy_profile(&i2p_profile(2)).unwrap();
    let policy = |rung: Rung| RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![rung],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    };
    let torrent = Consumer::Torrent(TorrentScope::Default);
    for consumer in [Consumer::Server(1), Consumer::Outbound, Consumer::SignIn] {
        for rung in [Rung::Proxy { id: 2 }, Rung::Chain { ids: vec![1, 2] }] {
            assert_eq!(
                refused(db.save_proxy_routing_policy(consumer, &policy(rung.clone()))),
                "ROUTE_I2P_TORRENT_ONLY",
                "{consumer:?} {rung:?}"
            );
        }
        // The legacy shape too.
        assert_eq!(
            refused(db.save_proxy_routing_policy(
                consumer,
                &RoutingPolicy {
                    proxy_ids: vec![2],
                    allow_direct: false,
                    ..Default::default()
                }
            )),
            "ROUTE_I2P_TORRENT_ONLY"
        );
    }
    for consumer in [torrent, Consumer::Rss(3), Consumer::CrossSeedSearch] {
        for rung in [Rung::Proxy { id: 2 }, Rung::Chain { ids: vec![1, 2] }] {
            db.save_proxy_routing_policy(consumer, &policy(rung))
                .unwrap();
        }
        assert_eq!(
            refused(
                db.save_proxy_routing_policy(consumer, &policy(Rung::Chain { ids: vec![2, 1] }))
            ),
            "ROUTE_I2P_LAST_HOP",
            "{consumer:?}"
        );
        let mixed = ladder_policy(vec![Rung::Proxy { id: 2 }, Rung::Proxy { id: 1 }], false);
        assert_eq!(
            refused(db.save_proxy_routing_policy(consumer, &mixed)),
            "ROUTE_I2P_NOT_MIXED",
            "{consumer:?}"
        );
    }

    // A SOCKS5 pool a server routes over cannot become an I2P pool.
    let mut pool = db
        .create_proxy_pool(&ProxyPool {
            id: 0,
            name: "Region".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![1],
            enabled: true,
        })
        .unwrap();
    db.save_proxy_routing_policy(Consumer::Server(1), &policy(Rung::Pool { id: pool.id }))
        .unwrap();
    pool.kind = ProxyKind::I2p;
    pool.member_ids = vec![2];
    assert_eq!(
        refused(db.update_proxy_pool(&pool)),
        "ROUTE_I2P_TORRENT_ONLY"
    );
}

fn ladder_policy(rungs: Vec<Rung>, direct_fallback: bool) -> RoutingPolicy {
    RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs,
                direct_fallback,
            },
        }],
        ..Default::default()
    }
}

// A torrent route that reaches I2P is saved only when it reaches nothing
// else, and a pool edit that would put I2P beside a clearnet exit is refused
// the same way.
#[test]
fn a_torrent_route_does_not_mix_i2p_with_anything_else() {
    let db = Database::open_in_memory().unwrap();
    db.save_proxy_profile(&profile(1)).unwrap();
    db.save_proxy_profile(&i2p_profile(2)).unwrap();
    db.save_proxy_profile(&i2p_profile(3)).unwrap();
    db.save_proxy_profile(&profile(4)).unwrap();
    let torrent = Consumer::Torrent(TorrentScope::Default);
    for policy in [
        ladder_policy(vec![Rung::Proxy { id: 2 }], true),
        ladder_policy(vec![Rung::Proxy { id: 2 }, Rung::Proxy { id: 1 }], false),
        ladder_policy(vec![Rung::Proxy { id: 1 }, Rung::Proxy { id: 2 }], false),
    ] {
        assert_eq!(
            refused(db.save_proxy_routing_policy(torrent, &policy)),
            "ROUTE_I2P_NOT_MIXED",
            "{policy:?}"
        );
    }
    db.save_proxy_routing_policy(
        torrent,
        &ladder_policy(vec![Rung::Proxy { id: 2 }, Rung::Proxy { id: 3 }], false),
    )
    .unwrap();

    let mut pool = db
        .create_proxy_pool(&ProxyPool {
            id: 0,
            name: "Region".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![1],
            enabled: true,
        })
        .unwrap();
    let category = Consumer::Torrent(TorrentScope::Category(4));
    assert_eq!(
        refused(db.save_proxy_routing_policy(
            category,
            &ladder_policy(
                vec![Rung::Pool { id: pool.id }, Rung::Chain { ids: vec![4, 3] }],
                false,
            ),
        )),
        "ROUTE_I2P_NOT_MIXED"
    );
    db.save_proxy_routing_policy(
        category,
        &ladder_policy(vec![Rung::Pool { id: pool.id }], false),
    )
    .unwrap();
    db.save_proxy_routing_policy(
        Consumer::Torrent(TorrentScope::Category(5)),
        &ladder_policy(
            vec![Rung::Proxy { id: 4 }, Rung::Pool { id: pool.id }],
            false,
        ),
    )
    .unwrap();
    // Now an I2P pool beside the SOCKS5 rung of category 5's route.
    pool.kind = ProxyKind::I2p;
    pool.member_ids = vec![3];
    assert_eq!(refused(db.update_proxy_pool(&pool)), "ROUTE_I2P_NOT_MIXED");
}

// A restore brings in no route a save would refuse: one that reaches I2P
// for a consumer other than a torrent, or beside a clearnet exit.
#[test]
fn a_restore_checks_its_routes_as_a_save_does() {
    let backup = |consumer: Consumer, policy: RoutingPolicy| {
        let source = Database::open_in_memory().unwrap();
        source.save_proxy_profile(&profile(1)).unwrap();
        source.save_proxy_profile(&i2p_profile(2)).unwrap();
        // Stored behind the save's checks, as an older or edited bundle may hold it.
        insert_route_for(&source, consumer, policy.route());
        let archive = source.export_logical_backup().unwrap();
        let mut target = Database::open_in_memory().unwrap();
        target.set_encryption_key(source.encryption_key().unwrap().clone());
        let result = target.import_logical_backup(
            &archive.staging.path().join("tables"),
            &archive.tables,
            archive.schema_version,
        );
        (target, result)
    };
    let torrent = Consumer::Torrent(TorrentScope::Default);
    for (consumer, policy, code) in [
        (
            Consumer::Server(1),
            ladder_policy(vec![Rung::Proxy { id: 2 }], false),
            "ROUTE_I2P_TORRENT_ONLY",
        ),
        (
            torrent,
            ladder_policy(vec![Rung::Proxy { id: 2 }], true),
            "ROUTE_I2P_NOT_MIXED",
        ),
        (
            torrent,
            ladder_policy(vec![Rung::Chain { ids: vec![2, 1] }], false),
            "ROUTE_I2P_LAST_HOP",
        ),
    ] {
        let (target, result) = backup(consumer, policy);
        assert_eq!(refused(result), code);
        // Nothing of the refused bundle was kept.
        assert!(target.list_proxy_profiles().unwrap().is_empty());
    }
    let (target, result) = backup(
        torrent,
        ladder_policy(vec![Rung::Chain { ids: vec![1, 2] }], false),
    );
    result.unwrap();
    assert_eq!(target.list_proxy_profiles().unwrap().len(), 2);
}

// The rule that names every tracker on I2P, if one does.
fn i2p_rule(db: &Database) -> Option<crate::settings::model::TrackerRule> {
    let mut rules = db.list_tracker_rules().unwrap();
    rules.retain(|rule| rule.host_patterns.iter().any(|host| host == "*.i2p"));
    assert!(rules.len() <= 1, "{rules:?}");
    rules.pop()
}

// The first I2P proxy turned on brings a tracker rule for `*.i2p`, routed
// through that proxy and nothing else.
#[test]
fn the_first_i2p_proxy_turned_on_adds_a_routed_tracker_rule() {
    adds_the_i2p_rule_once(&Database::open_in_memory().unwrap());
}

#[tokio::test]
async fn postgres_adds_the_i2p_tracker_rule_once() {
    let Some((admin, schema, url)) =
        crate::persistence::connection::test_schema::create_postgres_test_schema("i2p_rule").await
    else {
        return;
    };
    tokio::task::spawn_blocking(move || {
        let target = crate::persistence::database_target::DatabaseTarget::PostgresUrl(url);
        let mut db = Database::open_target(target).unwrap();
        db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
        adds_the_i2p_rule_once(&db);
    })
    .await
    .unwrap();
    crate::persistence::connection::test_schema::execute_schema_ddl(
        &admin,
        format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
    )
    .await;
}

fn adds_the_i2p_rule_once(db: &Database) {
    db.save_proxy_profile(&profile(1)).unwrap();
    let mut router = ProxyProfile {
        enabled: false,
        ..i2p_profile(2)
    };
    db.save_proxy_profile(&router).unwrap();
    assert!(db.list_tracker_rules().unwrap().is_empty());

    router.enabled = true;
    router.revision += 1;
    db.save_proxy_profile(&router).unwrap();
    let rule = i2p_rule(db).unwrap();
    assert_eq!(rule.name, "I2P");
    assert!(rule.torrent_route);
    let consumer = Consumer::Torrent(TorrentScope::TrackerRule(rule.id));
    let route = db.saved_routing_policy(consumer).unwrap().unwrap();
    assert_eq!(
        route.legs,
        ladder_policy(vec![Rung::Proxy { id: 2 }], false).legs
    );
    assert_eq!(route.failover, Failover::Hold);
    // No other torrent's route changes.
    assert!(
        db.saved_routing_policy(Consumer::Torrent(TorrentScope::Default))
            .unwrap()
            .is_none()
    );

    // Deleted, it stays deleted.
    assert!(db.delete_tracker_rule(rule.id).unwrap());
    db.save_proxy_profile(&i2p_profile(3)).unwrap();
    assert!(db.list_tracker_rules().unwrap().is_empty());
}

// The rule comes once: an edit or a deletion of it stands when I2P is turned
// off and on, when another I2P proxy is added, and after a restore.
#[test]
fn the_i2p_tracker_rule_is_never_put_back() {
    let db = Database::open_in_memory().unwrap();
    let mut router = i2p_profile(1);
    let mut toggle = |db: &Database| {
        for enabled in [false, true] {
            router.enabled = enabled;
            router.revision += 1;
            db.save_proxy_profile(&router).unwrap();
        }
    };
    db.save_proxy_profile(&i2p_profile(1)).unwrap();
    let mut rule = i2p_rule(&db).unwrap();
    rule.name = "Mine".into();
    rule.torrent_route = false;
    assert!(db.update_tracker_rule(&rule, 1).unwrap());
    toggle(&db);
    db.save_proxy_profile(&i2p_profile(2)).unwrap();
    let [kept] = db.list_tracker_rules().unwrap().try_into().unwrap();
    assert_eq!((kept.name.as_str(), kept.torrent_route), ("Mine", false));

    assert!(db.delete_tracker_rule(rule.id).unwrap());
    toggle(&db);
    db.save_proxy_profile(&i2p_profile(3)).unwrap();
    assert!(db.list_tracker_rules().unwrap().is_empty());

    let archive = db.export_logical_backup().unwrap();
    let mut target = Database::open_in_memory().unwrap();
    target.set_encryption_key(db.encryption_key().unwrap().clone());
    target
        .import_logical_backup(
            &archive.staging.path().join("tables"),
            &archive.tables,
            archive.schema_version,
        )
        .unwrap();
    target.save_proxy_profile(&i2p_profile(4)).unwrap();
    assert!(target.list_tracker_rules().unwrap().is_empty());
}

// A rule the operator made for `*.i2p` first is left as it is, and one that
// only has the name does not stop the rule being added under another.
#[test]
fn the_i2p_tracker_rule_yields_to_the_operators_own() {
    let rule = |name: &str, host: &str| crate::settings::model::TrackerRule {
        name: name.into(),
        host_patterns: vec![crate::settings::model::TrackerRule::pattern(host).unwrap()],
        ..Default::default()
    };
    let db = Database::open_in_memory().unwrap();
    db.insert_tracker_rule(&rule("Own", "*.i2p"), 1).unwrap();
    db.save_proxy_profile(&i2p_profile(1)).unwrap();
    let [kept] = db.list_tracker_rules().unwrap().try_into().unwrap();
    assert_eq!((kept.name.as_str(), kept.torrent_route), ("Own", false));

    let db = Database::open_in_memory().unwrap();
    db.insert_tracker_rule(&rule("i2p", "tracker.example.test"), 1)
        .unwrap();
    db.save_proxy_profile(&i2p_profile(1)).unwrap();
    assert_eq!(i2p_rule(&db).unwrap().name, "I2P 2");
}
