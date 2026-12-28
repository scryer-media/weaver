// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 206 is SQL alone: what links a secret, beside what 205 held.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// One of each of what links a secret, and a secret, as 205 held them.
pub(crate) const OWNERS: &str = "
    INSERT INTO secrets (id, name, name_key, value, created_at_ms, updated_at_ms)
        VALUES ('a1', 'Token', 'token', 'sealed', 1, 1);
    INSERT INTO webhooks (id, name, enabled, method, address, destination, route_kind,
                          content_type, created_at, updated_at)
        VALUES (4, 'Phone', 1, 'post', 'sealed', 'https://example.invalid', 'outbound', 'json', 1, 1);
    INSERT INTO cross_seed_search_sources (id, name, method, url, enabled)
        VALUES (7, 'Source', 'get', 'https://example.invalid/', 1);
    INSERT INTO rss_feeds (id, name, url) VALUES (9, 'Feed', 'https://example.invalid/');
    INSERT INTO script_instances (id, name, script, trigger_kind, enabled, blocking, run_order,
                                  created_at_ms, updated_at_ms)
        VALUES ('j1', 'Job', 'a.sh', 'scan', TRUE, FALSE, 1, 1, 1);
    INSERT INTO dns_server_lists (id, name, servers) VALUES (3, 'List', '{}');
    INSERT INTO settings (key, value) VALUES ('torrent.blocklist', 'https://example.invalid/');";

const LINKS: [&str; 7] = [
    "INSERT INTO webhook_secrets (webhook_id, slot, secret_id) VALUES (4, 'address', 'a1')",
    "INSERT INTO search_source_secrets (search_source_id, secret_id) VALUES (7, 'a1')",
    "INSERT INTO rss_feed_secrets (feed_id, slot, secret_id) VALUES (9, 'url', 'a1')",
    "INSERT INTO rss_feed_secrets (feed_id, slot, secret_id) VALUES (9, 'password', 'a1')",
    "INSERT INTO script_instance_input_secrets (instance_id, secret_id) VALUES ('j1', 'a1')",
    "INSERT INTO dns_server_list_secrets (server_list_id, secret_id) VALUES (3, 'a1')",
    "INSERT INTO setting_secrets (setting_key, secret_id) VALUES ('torrent.blocklist', 'a1')",
];

pub(crate) async fn links_hold_their_secret_and_leave_with_their_owner(db: &StoreDatastore) {
    let run = |sql: &'static str| SqlRuntime::execute(db.write_exec(), sql, &[]);
    for link in LINKS {
        run(link).await.unwrap();
        assert!(run(link).await.is_err(), "a link is kept once");
    }
    for unknown_slot in [
        "INSERT INTO webhook_secrets (webhook_id, slot, secret_id) VALUES (4, 'title', 'a1')",
        "INSERT INTO rss_feed_secrets (feed_id, slot, secret_id) VALUES (9, 'title', 'a1')",
    ] {
        assert!(run(unknown_slot).await.is_err());
    }

    for owner in [
        "DELETE FROM webhooks WHERE id = 4",
        "DELETE FROM cross_seed_search_sources WHERE id = 7",
        "DELETE FROM rss_feeds WHERE id = 9",
        "DELETE FROM script_instances WHERE id = 'j1'",
        "DELETE FROM dns_server_lists WHERE id = 3",
        "DELETE FROM settings WHERE key = 'torrent.blocklist'",
    ] {
        assert!(run("DELETE FROM secrets").await.is_err(), "it is linked");
        assert_eq!(run(owner).await.unwrap(), 1);
    }
    assert_eq!(run("DELETE FROM secrets").await.unwrap(), 1);
}

#[tokio::test]
async fn a_link_holds_its_secret_and_leaves_with_its_owner() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(205, &directory, OWNERS).await;
    links_hold_their_secret_and_leave_with_their_owner(&db.datastore()).await;
}
