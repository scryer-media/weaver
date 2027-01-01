// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::Database;
use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::persistence::encryption::{EncryptionKey, is_encrypted};
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::proxies::{
    Consumer, LegPath, NetworkRuntime, ProxiesPersistenceQueries, ProxyKind, ProxyProfile,
    ProxyRuntime, RouteLeg, RoutingPolicy, Rung,
};
use weaver_server_settings::categories::persistence::CategoriesPersistenceQueries;
use weaver_server_settings::categories::queries::CategoriesQueries;

const PASSWORD: &str = "private-password";

fn database() -> Database {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    db
}

fn nas(name: &str) -> ShareConfig {
    ShareConfig {
        id: 0,
        name: name.into(),
        host: "nas.invalid".into(),
        port: 1445,
        share: "media".into(),
        username: "media-writer".into(),
        domain: "HOME".into(),
        password: Some(PASSWORD.into()),
        require_encryption: true,
        verify_uploads: true,
    }
}

fn stored_password(db: &Database, id: u32) -> Option<String> {
    let store = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            store.read_exec(),
            "SELECT password FROM smb_shares WHERE id = {}",
            &[SqlArg::I64(i64::from(id))],
        )
        .await?
        .unwrap()
        .opt_text("password")
    })
    .unwrap()
}

#[test]
fn a_share_is_saved_listed_changed_and_deleted_with_its_route() {
    let db = database();
    let id = db.insert_share(&nas("nas")).unwrap();
    let other = db.insert_share(&nas("other")).unwrap();
    assert_ne!(id, other);
    let mut saved = ShareConfig { id, ..nas("nas") };
    assert_eq!(db.share(id).unwrap(), Some(saved.clone()));
    assert_eq!(
        db.list_shares().unwrap(),
        [
            saved.clone(),
            ShareConfig {
                id: other,
                ..nas("other")
            }
        ]
    );
    assert_eq!(
        db.share_names().unwrap(),
        [(id, "nas".to_string()), (other, "other".to_string())]
    );

    // An update without a password keeps the stored one.
    let changed = ShareConfig {
        name: "attic".into(),
        port: 445,
        require_encryption: false,
        password: None,
        ..saved.clone()
    };
    assert!(db.update_share(&changed).unwrap());
    saved = ShareConfig {
        password: Some(PASSWORD.into()),
        ..changed
    };
    assert_eq!(db.share(id).unwrap(), Some(saved.clone()));
    // One with a password replaces it.
    saved.password = Some("replacement".into());
    assert!(db.update_share(&saved).unwrap());
    assert_eq!(db.share(id).unwrap(), Some(saved));

    let policy = RoutingPolicy::default();
    for share in [id, other] {
        db.save_proxy_routing_policy(Consumer::Share(share), &policy)
            .unwrap();
    }
    assert!(db.delete_share(id).unwrap());
    assert_eq!(db.share(id).unwrap(), None);
    assert!(!db.share_exists(id).unwrap());
    assert_eq!(db.saved_routing_policy(Consumer::Share(id)).unwrap(), None);
    // The other share and its route stay.
    assert!(db.share_exists(other).unwrap());
    assert!(
        db.saved_routing_policy(Consumer::Share(other))
            .unwrap()
            .is_some()
    );
    assert!(!db.delete_share(id).unwrap());
    assert!(!db.update_share(&ShareConfig { id, ..nas("gone") }).unwrap());
}

#[test]
fn a_name_another_share_holds_is_refused() {
    let db = database();
    let first = db.insert_share(&nas("nas")).unwrap();
    let second = db.insert_share(&nas("other")).unwrap();
    assert!(matches!(
        db.insert_share(&nas("nas")),
        Err(ShareStoreError::Invalid(ShareInvalid::NameTaken))
    ));
    assert!(matches!(
        db.update_share(&ShareConfig {
            id: second,
            ..nas("nas")
        }),
        Err(ShareStoreError::Invalid(ShareInvalid::NameTaken))
    ));
    // A share keeps its own name.
    assert!(
        db.update_share(&ShareConfig {
            id: first,
            ..nas("nas")
        })
        .unwrap()
    );
    assert_eq!(db.share_names().unwrap()[1], (second, "other".to_string()));
}

#[test]
fn an_invalid_share_is_not_saved() {
    let db = database();
    assert!(matches!(
        db.insert_share(&ShareConfig {
            port: 0,
            ..nas("nas")
        }),
        Err(ShareStoreError::Invalid(ShareInvalid::PortZero))
    ));
    assert!(db.list_shares().unwrap().is_empty());
}

#[test]
fn a_stored_password_is_sealed_and_a_wrong_key_is_refused() {
    let mut db = database();
    let id = db.insert_share(&nas("nas")).unwrap();
    let stored = stored_password(&db, id).unwrap();
    assert!(is_encrypted(&stored));
    assert!(!stored.contains(PASSWORD));

    // The start-up check knows the table.
    assert!(db.has_encrypted_credentials().unwrap());
    let other = EncryptionKey::generate();
    assert!(db.validate_encrypted_credentials(&other).is_err());

    db.set_encryption_key(other);
    assert!(matches!(
        db.share(id),
        Err(ShareStoreError::PasswordUnreadable { share }) if share == id
    ));
    assert!(matches!(
        db.list_shares(),
        Err(ShareStoreError::PasswordUnreadable { share }) if share == id
    ));
    // The names need no password.
    assert_eq!(db.share_names().unwrap(), [(id, "nas".to_string())]);
}

#[test]
fn a_plain_text_password_is_sealed_at_start_up() {
    let db = database();
    let id = db.insert_share(&nas("nas")).unwrap();
    let store = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            store.write_exec(),
            "UPDATE smb_shares SET password = {} WHERE id = {}",
            &[
                SqlArg::Text("legacy".to_string()),
                SqlArg::I64(i64::from(id)),
            ],
        )
        .await
    })
    .unwrap();
    db.migrate_plaintext_credentials().unwrap();
    assert!(is_encrypted(&stored_password(&db, id).unwrap()));
    assert_eq!(
        db.share(id).unwrap().unwrap().password.as_deref(),
        Some("legacy")
    );
}

#[test]
fn a_share_a_category_sends_to_is_not_deleted() {
    let db = database();
    let id = db.insert_share(&nas("nas")).unwrap();
    let mut films = weaver_server_settings::categories::CategoryConfig::named("Films".into());
    films.id = 1;
    films.share_dest = Some(weaver_server_settings::categories::ShareDestination {
        share_id: id,
        folder: "Media/Films".into(),
    });
    db.insert_category(&films).unwrap();
    assert_eq!(
        db.list_categories().unwrap()[0].share_dest,
        films.share_dest
    );

    assert!(matches!(
        db.delete_share(id),
        Err(ShareStoreError::InUse { category }) if category == "Films"
    ));
    assert!(db.share_exists(id).unwrap());

    films.share_dest = None;
    db.update_category(&films).unwrap();
    assert_eq!(db.list_categories().unwrap()[0].share_dest, None);
    assert!(db.delete_share(id).unwrap());
}

#[test]
fn the_verify_setting_is_saved() {
    let db = database();
    let share = ShareConfig {
        verify_uploads: false,
        ..nas("nas")
    };
    let id = db.insert_share(&share).unwrap();
    assert!(!db.share(id).unwrap().unwrap().verify_uploads);
}

#[test]
fn every_saved_share_is_a_routing_consumer() {
    let db = database();
    let id = db.insert_share(&nas("nas")).unwrap();
    let shares: Vec<_> = ProxyRuntime::consumer_labels(&db)
        .unwrap()
        .into_iter()
        .filter(|(consumer, _, _)| matches!(consumer, Consumer::Share(_)))
        .collect();
    assert_eq!(shares, [(Consumer::Share(id), "nas".to_string(), 4)]);
}

#[test]
fn the_search_for_servers_is_a_routing_consumer() {
    let labels = ProxyRuntime::consumer_labels(&database()).unwrap();
    assert!(labels.contains(&(Consumer::ShareDiscovery, "SMB server search".to_string(), 4)));
}

fn listener() -> std::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn target(listener: &std::net::TcpListener) -> ShareTarget {
    ShareTarget {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        share: "media".into(),
    }
}

fn nothing_waits(listener: &std::net::TcpListener) -> bool {
    matches!(
        listener.accept(),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
    )
}

async fn network(db: &Database) -> Arc<NetworkRuntime> {
    let network = NetworkRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    network.reload().await.unwrap();
    network
}

// The kind of refusal, for a stream that has no `Debug`.
async fn refusal(network: &Arc<NetworkRuntime>, share: u32, to: &ShareTarget) -> DialRefused {
    match ShareRouteDial::new(network.clone(), Consumer::Share(share))
        .dial(to)
        .await
    {
        Ok(_) => panic!("the dial was carried"),
        Err(refused) => refused,
    }
}

#[tokio::test]
async fn a_share_is_dialled_on_its_route_until_it_is_deleted() {
    let db = database();
    let id = db.insert_share(&nas("nas")).unwrap();
    db.save_proxy_routing_policy(Consumer::Share(id), &RoutingPolicy::default())
        .unwrap();
    let network = network(&db).await;
    let listener = tokio::net::TcpListener::from_std(listener()).unwrap();
    let to = ShareTarget {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        share: "media".into(),
    };
    let mut stream = ShareRouteDial::new(network.clone(), Consumer::Share(id))
        .dial(&to)
        .await
        .unwrap();
    let (mut served, _) = listener.accept().await.unwrap();
    stream.write_all(b"ping").await.unwrap();
    let mut heard = [0; 4];
    served.read_exact(&mut heard).await.unwrap();
    assert_eq!(&heard, b"ping");
    served.write_all(b"pong").await.unwrap();
    stream.read_exact(&mut heard).await.unwrap();
    assert_eq!(&heard, b"pong");

    assert!(db.delete_share(id).unwrap());
    network.reload().await.unwrap();
    assert_eq!(refusal(&network, id, &to).await, DialRefused::RouteDown);
    network.shutdown().await;
}

// The saved route is the only way out: with its one proxy disabled nothing
// reaches the server, though this host could.
#[tokio::test]
async fn a_share_whose_route_is_down_is_not_dialled() {
    let db = database();
    let id = db.insert_share(&nas("nas")).unwrap();
    let proxy = db
        .save_proxy_profile(&ProxyProfile {
            enabled: false,
            ..proxy()
        })
        .unwrap();
    let policy = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id: proxy.id }],
                direct_fallback: false,
            },
        }],
        ..RoutingPolicy::default()
    };
    db.save_proxy_routing_policy(Consumer::Share(id), &policy)
        .unwrap();
    let network = network(&db).await;
    let listener = listener();
    assert_eq!(
        refusal(&network, id, &target(&listener)).await,
        DialRefused::RouteDown
    );
    assert!(nothing_waits(&listener));
    network.shutdown().await;
}

// A server that is not saved is reached on the route of the search, and by
// no other way when that is down.
#[tokio::test]
async fn an_unsaved_server_is_dialled_on_the_searchs_route() {
    let db = database();
    let direct = network(&db).await;
    let listener = listener();
    let to = target(&listener);
    let dialled = ShareRouteDial::new(direct.clone(), Consumer::ShareDiscovery)
        .dial(&to)
        .await;
    assert!(dialled.is_ok());
    assert!(!nothing_waits(&listener));
    direct.shutdown().await;

    let down = db
        .save_proxy_profile(&ProxyProfile {
            enabled: false,
            ..proxy()
        })
        .unwrap();
    let policy = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id: down.id }],
                direct_fallback: false,
            },
        }],
        ..RoutingPolicy::default()
    };
    db.save_proxy_routing_policy(Consumer::ShareDiscovery, &policy)
        .unwrap();
    let network = network(&db).await;
    let host = ShareHost {
        consumer: Consumer::ShareDiscovery,
        host: to.host.clone(),
        port: to.port,
        username: "media-writer".into(),
        domain: String::new(),
        password: PASSWORD.into(),
        require_encryption: false,
    };
    let listed = list_host_shares(&RoutedLister(network.clone()), &host).await;
    assert!(
        matches!(listed, Err(ShareError::Dial(DialRefused::RouteDown))),
        "{listed:?}"
    );
    assert!(nothing_waits(&listener));
    network.shutdown().await;
}

#[tokio::test]
async fn a_share_without_a_password_is_refused_before_any_dial() {
    let db = database();
    let listener = listener();
    let mut share = ShareConfig {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        password: None,
        ..nas("nas")
    };
    share.id = db.insert_share(&share).unwrap();
    let network = network(&db).await;
    for password in [None, Some(String::new())] {
        share.password = password;
        let refused = connect_share(network.clone(), &share).await.err();
        assert!(matches!(refused, Some(ShareError::SignInRefused)));
    }
    assert!(nothing_waits(&listener));
    network.shutdown().await;
}

pub(super) fn proxy() -> ProxyProfile {
    ProxyProfile {
        dns_profile_id: 0,
        id: 1,
        name: "fixture".into(),
        kind: ProxyKind::Socks5,
        enabled: true,
        host: "proxy.invalid".into(),
        port: 1080,
        dns_servers: vec![],
        tunnel_addresses: vec![],
        peer_public_key: None,
        mtu: 1420,
        keepalive_seconds: None,
        timeout_seconds: 1,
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
