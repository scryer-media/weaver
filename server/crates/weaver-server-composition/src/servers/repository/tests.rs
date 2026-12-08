// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::servers::persistence::ServersPersistenceQueries;
use crate::servers::service_queries::ServersServiceInternalQueries;
use std::path::PathBuf;

use super::*;
use crate::servers::{ServerConfig, ServerDownloadQuotaConfig};

fn server(id: u32) -> ServerConfig {
    ServerConfig {
        id,
        host: format!("news-{id}.example.com"),
        port: 563,
        tls: true,
        username: None,
        password: None,
        connections: 4,
        active: true,
        supports_pipelining: false,
        pipelining_depth: None,
        tls_name_mismatch_certificate_der: None,
        posting_allowed: false,
        priority: 0,
        backfill: false,
        retention_days: 0,
        max_download_speed: 0,
        download_quota: ServerDownloadQuotaConfig::default(),
        tls_ca_cert: None::<PathBuf>,
    }
}

// Replacing the list upserts every given server and deletes the others,
// with their download and posting routes, in statements of many rows.
// More servers than one statement holds cross a chunk boundary both ways.
// Kept rows are the same as one statement per server made them: the list
// read back is every given server, field for field, the password included.
#[test]
fn replacing_servers_deletes_the_removed_servers_routes() {
    use crate::proxies::{
        Consumer, LegPath, ProxiesPersistenceQueries, RouteLeg, RoutingPolicy, SYSTEM_EGRESS_ID,
    };
    use weaver_server_db::persistence::sql_runtime::{SqlEngine, max_rows_for_engine};
    use weaver_server_net::servers::queries::ServersQueries;

    let db = Database::open_in_memory().unwrap();
    let many = max_rows_for_engine(SqlEngine::Sqlite, 23) as u32 * 2 + 5;
    let first: Vec<_> = (1..=many).map(server).collect();
    db.replace_servers(&first).unwrap();
    let direct = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Direct,
        }],
        ..Default::default()
    };
    for id in [1, 2, many] {
        db.save_proxy_routing_policy(Consumer::Server(id), &direct)
            .unwrap();
        db.save_proxy_routing_policy(Consumer::Post(id), &direct)
            .unwrap();
    }

    // Keep 2 and the upper half, changed; drop 1, the rest of the lower
    // half and `many`; add two new ids.
    let kept_from = many / 2;
    let mut second: Vec<_> = std::iter::once(2)
        .chain(kept_from..many)
        .chain([many + 1, many + 2])
        .map(|id| {
            let mut server = server(id);
            server.connections = 9;
            server.password = Some(format!("secret-{id}"));
            server.posting_allowed = id % 2 == 0;
            server
        })
        .collect();
    db.replace_servers(&second).unwrap();

    let mut listed = db.list_servers().unwrap();
    listed.sort_by_key(|server| server.id);
    second.sort_by_key(|server| server.id);
    // `ServerConfig` has no `PartialEq`: compare every field through its
    // debug form, and the passwords on their own.
    assert_eq!(format!("{listed:?}"), format!("{second:?}"));
    let passwords = |servers: &[ServerConfig]| {
        servers
            .iter()
            .map(|server| server.password.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(passwords(&listed), passwords(&second));
    for id in [1, many] {
        assert_eq!(db.saved_routing_policy(Consumer::Server(id)).unwrap(), None);
        assert_eq!(db.saved_routing_policy(Consumer::Post(id)).unwrap(), None);
    }
    assert!(
        db.saved_routing_policy(Consumer::Server(2))
            .unwrap()
            .is_some()
    );
    assert!(
        db.saved_routing_policy(Consumer::Post(2))
            .unwrap()
            .is_some()
    );
}

#[test]
fn usage_roundtrip_reset_and_delete_cascade() {
    let db = Database::open_in_memory().unwrap();
    db.insert_server(&server(7)).unwrap();
    let start = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let end = DateTime::from_timestamp(1_700_086_400, 0).unwrap();
    let updated_at = DateTime::from_timestamp(1_700_000_123, 0).unwrap();
    let usage = ServerDownloadUsage {
        server_id: 7,
        lifetime_bytes: 5_000,
        quota_baseline_bytes: 1_000,
        window_start: Some(start),
        window_end: Some(end),
        updated_at,
    };

    db.upsert_server_download_usage(&usage).unwrap();
    assert_eq!(db.server_download_usage(7).unwrap(), Some(usage.clone()));
    let mut updated_server = server(7);
    updated_server.connections = 8;
    db.replace_servers(&[updated_server]).unwrap();
    assert_eq!(db.server_download_usage(7).unwrap(), Some(usage.clone()));
    assert_eq!(db.list_server_download_usage().unwrap(), vec![usage]);

    let reset = db.reset_server_download_usage(7).unwrap();
    assert_eq!(reset.lifetime_bytes, 5_000);
    assert_eq!(reset.quota_baseline_bytes, 5_000);
    assert_eq!(reset.used_bytes(), 0);
    assert_eq!(reset.window_start, None);
    assert_eq!(reset.window_end, None);

    assert!(db.delete_server(7).unwrap());
    assert_eq!(db.server_download_usage(7).unwrap(), None);
}
