// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 215 is SQL alone: a proxy a key was registered for before it
//! keeps its row, with the DNS servers that key came with not known.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// A proxy as 214 held it, made from an account's server.
pub(crate) const PROXY: &str = r#"
    INSERT INTO proxy_profiles (id, config, vpn_account_id, vpn_endpoint)
        VALUES (1, '{"id":1,"name":"se","kind":"WireGuard","enabled":true,"host":"192.0.2.1","port":1337,"dns_servers":["10.0.0.242"],"tunnel_addresses":["10.1.0.1/32"],"peer_public_key":null,"mtu":1280,"keepalive_seconds":25,"timeout_seconds":30,"host_key_fingerprint":null,"revision":3}', 7, 'se');"#;

pub(crate) async fn a_proxy_before_it_has_none_known(db: &StoreDatastore) {
    let rows = SqlRuntime::fetch_all(
        db.read_exec(),
        "SELECT config, vpn_account_id, vpn_endpoint, registered_dns_servers FROM proxy_profiles",
        &[],
    )
    .await
    .unwrap();
    let [row] = rows.as_slice() else {
        panic!("one proxy, not {}", rows.len());
    };
    assert!(PROXY.contains(&row.text("config").unwrap()));
    assert_eq!(row.i64("vpn_account_id").unwrap(), 7);
    assert_eq!(row.text("vpn_endpoint").unwrap(), "se");
    assert_eq!(row.opt_text("registered_dns_servers").unwrap(), None);
}

#[tokio::test]
async fn a_proxy_registered_before_it_keeps_its_row() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(214, &directory, PROXY).await;
    a_proxy_before_it_has_none_known(&db.datastore()).await;
}
