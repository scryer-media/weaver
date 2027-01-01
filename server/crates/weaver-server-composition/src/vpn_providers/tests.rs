// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// VPN provider accounts and their server lists on the composed database,
// on SQLite and, when `WEAVER_TEST_POSTGRES_URL` names one, on Postgres.

use super::*;
use crate::persistence::Database;
use crate::persistence::WriteLabel;
use crate::persistence::connection::test_schema::create_postgres_test_schema;
use crate::persistence::database_target::DatabaseTarget;
use crate::persistence::encryption::EncryptionKey;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime, StoreDatastore};
use crate::proxies::{
    Consumer, LegPath, ProxiesNetworkPersistenceQueries, ProxiesPersistenceQueries, ProxyKind,
    ProxyPool, ProxyProfile, ProxyRemoval, RouteLeg, RoutingPolicy, Rung, SYSTEM_EGRESS_ID,
};
use weaver_server_net_runtime::vpn_providers::persistence::ServerAttribute;

const KEY: &str = "yAnz5TF+lXXJte14tji3zlMNq+hd2rYUIgJBgB3fBmk=";
const PEER: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";

fn sqlite() -> Database {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    db
}

async fn postgres(test: &str) -> Option<(Database, sqlx::PgPool, String)> {
    let (admin, schema, url) = create_postgres_test_schema(&format!("vpn_{test}")).await?;
    let mut db = tokio::task::spawn_blocking(move || {
        Database::open_target(DatabaseTarget::PostgresUrl(url)).unwrap()
    })
    .await
    .unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    Some((db, admin, schema))
}

async fn drop_schema(admin: sqlx::PgPool, schema: String) {
    let store = StoreDatastore::Postgres { pool: admin };
    SqlRuntime::execute(
        store.write_exec(),
        &format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
        &[],
    )
    .await
    .unwrap();
}

fn tunnel() -> AccountTunnel {
    AccountTunnel {
        private_key: KEY.into(),
        preshared_key: None,
        tunnel_addresses: vec!["10.2.0.2/32".into()],
        dns_servers: vec!["10.2.0.1".parse().unwrap()],
        mtu: None,
        keepalive_seconds: None,
        natpmp: true,
    }
}

fn server(ip: &str, name: &str, country: &str, city: &str) -> ProviderServer {
    ProviderServer {
        entry_ipv4: Some(ip.parse().unwrap()),
        entry_ipv6: None,
        hostname: format!("{}.example.net", name.to_lowercase().replace('#', "-")),
        name: name.into(),
        country_code: String::new(),
        country: country.into(),
        region: "Europe".into(),
        city: city.into(),
        isp: String::new(),
        public_key: PEER.into(),
        categories: Vec::new(),
        port_forward: false,
        free: false,
        secure_core: false,
        tor: false,
        stream: false,
        owned: false,
        dedicated: false,
    }
}

fn servers() -> Vec<ProviderServer> {
    let mut list = Vec::new();
    for n in 0..40u8 {
        let (country, city) = if n % 2 == 0 {
            ("Switzerland", "Zurich")
        } else {
            ("Sweden", "Stockholm")
        };
        let mut row = server(
            &format!("192.0.2.{}", n + 1),
            &format!("S#{n:02}"),
            country,
            city,
        );
        row.port_forward = n % 4 == 0;
        if n % 5 == 0 {
            row.categories = vec!["P2P".into(), "Standard".into()];
        }
        list.push(row);
    }
    list
}

fn run<T: Send + 'static>(db: &Database, task: impl FnOnce(Database) -> T + Send + 'static) -> T {
    let db = db.clone();
    std::thread::spawn(move || task(db)).join().unwrap()
}

// Everything the store does, on one database.
fn exercise(db: Database) {
    let session = SessionBlob {
        format: SessionFormat::ProtonVpnV1,
        data: serde_json::json!({ "token": "t" }),
    };
    let account = db
        .insert_vpn_account(
            BuiltinProvider::ProtonVpn,
            "Home",
            Some(&session),
            Some(&tunnel()),
            0,
            1_000,
        )
        .unwrap();
    assert_eq!(account.state, VpnAccountState::Linked);
    assert_eq!(account.servers_fetched_at_ms, None);
    assert_eq!(db.vpn_account_session(account.id).unwrap(), Some(session));
    assert_eq!(db.vpn_account_tunnel(account.id).unwrap(), Some(tunnel()));
    // An account whose proxies each register a key holds no tunnel.
    let keyless = db
        .insert_vpn_account(BuiltinProvider::Pia, "Keyless", None, None, 0, 1_000)
        .unwrap();
    assert_eq!(db.vpn_account_tunnel(keyless.id).unwrap(), None);
    db.delete_vpn_account(keyless.id).unwrap();
    assert!(db.any_linked_vpn_account().unwrap());

    // A list is stored once; the same list again writes nothing and keeps
    // the time it last changed.
    let list = servers();
    assert!(db.replace_vpn_servers(account.id, &list, 2_000).unwrap());
    let mut reordered = list.clone();
    reordered.reverse();
    assert!(
        !db.replace_vpn_servers(account.id, &reordered, 3_000)
            .unwrap()
    );
    assert_eq!(
        db.vpn_account(account.id)
            .unwrap()
            .unwrap()
            .servers_fetched_at_ms,
        Some(2_000)
    );

    // Pages come in name order, each its own slice.
    let all = ServerFilter::default();
    assert_eq!(db.count_vpn_servers(account.id, &all).unwrap(), 40);
    let first = db.list_vpn_servers(account.id, &all, 10, 0).unwrap();
    let second = db.list_vpn_servers(account.id, &all, 10, 10).unwrap();
    assert_eq!(first.len(), 10);
    assert!(first.iter().all(|row| row.country == "Sweden"));
    assert!(first.windows(2).all(|pair| pair[0].name < pair[1].name));
    assert!(first.iter().all(|row| !second.contains(row)));
    let tail = db.list_vpn_servers(account.id, &all, 50, 35).unwrap();
    assert_eq!(tail.len(), 5);

    // Filters narrow in SQL.
    let swiss_forwarding = ServerFilter {
        country: Some("Switzerland".into()),
        port_forward: Some(true),
        ..ServerFilter::default()
    };
    assert_eq!(
        db.count_vpn_servers(account.id, &swiss_forwarding).unwrap(),
        10
    );
    let named = ServerFilter {
        name: Some("s#0".into()),
        ..ServerFilter::default()
    };
    assert_eq!(db.count_vpn_servers(account.id, &named).unwrap(), 10);
    let wildcard = ServerFilter {
        name: Some("%".into()),
        ..ServerFilter::default()
    };
    assert_eq!(db.count_vpn_servers(account.id, &wildcard).unwrap(), 0);
    let category = ServerFilter {
        category: Some("P2P".into()),
        ..ServerFilter::default()
    };
    let p2p = db.list_vpn_servers(account.id, &category, 50, 0).unwrap();
    assert_eq!(p2p.len(), 8);
    assert!(
        p2p.iter()
            .all(|row| row.categories == vec!["P2P".to_owned(), "Standard".to_owned()])
    );

    // Option lists are counted per value.
    let countries = db.vpn_server_countries(account.id).unwrap();
    assert_eq!(
        countries
            .iter()
            .map(|c| (c.name.as_str(), c.servers))
            .collect::<Vec<_>>(),
        vec![("Sweden", 20), ("Switzerland", 20)]
    );
    let cities = db
        .vpn_server_attribute_values(account.id, ServerAttribute::City, Some("Sweden"))
        .unwrap();
    assert_eq!(
        cities,
        vec![VpnCityOption {
            value: "Stockholm".into(),
            servers: 20
        }]
    );
    let categories = db
        .vpn_server_attribute_values(account.id, ServerAttribute::Category, None)
        .unwrap();
    assert_eq!(categories.len(), 2);

    // A proxy made from a server is linked to it, and is flagged once the
    // server leaves the list.
    let mut made = proxy_from_server(1, "S#00".into(), &list[0], &tunnel(), &DEFAULTS);
    made.revision = 1;
    let saved = db
        .save_vpn_proxy_profiles(account.id, vec![(made, list[0].endpoint())])
        .unwrap();
    assert_eq!(saved.len(), 1);
    let links = db.vpn_proxy_links(Some(account.id)).unwrap();
    assert_eq!(
        links,
        vec![VpnProxyLink {
            proxy_id: 1,
            account_id: account.id,
            endpoint: "192.0.2.1".into(),
            server_name: Some("S#00".into()),
        }]
    );

    // Several servers save as one write, an existing proxy among them, and
    // come back in the order given.
    let mut batch = Vec::new();
    for (id, server) in [(3, &list[2]), (1, &list[0]), (2, &list[1]), (4, &list[3])] {
        let mut proxy = proxy_from_server(id, format!("batch {id}"), server, &tunnel(), &DEFAULTS);
        proxy.revision = if id == 1 { 2 } else { 1 };
        batch.push((proxy, server.endpoint()));
    }
    let saved = db
        .save_vpn_proxy_profiles(account.id, batch.clone())
        .unwrap();
    assert_eq!(
        saved.iter().map(|p| (p.id, p.revision)).collect::<Vec<_>>(),
        vec![(3, 1), (1, 2), (2, 1), (4, 1)]
    );
    let linked = |db: &Database| {
        db.vpn_proxy_links(Some(account.id))
            .unwrap()
            .into_iter()
            .map(|link| (link.proxy_id, link.endpoint))
            .collect::<Vec<_>>()
    };
    let all_linked = vec![
        (1, "192.0.2.1".to_owned()),
        (2, "192.0.2.2".to_owned()),
        (3, "192.0.2.3".to_owned()),
        (4, "192.0.2.4".to_owned()),
    ];
    assert_eq!(linked(&db), all_linked);
    // A stale profile anywhere in the write refuses all of it.
    let mut stale = batch.clone();
    for (proxy, _) in &mut stale {
        proxy.revision = if proxy.id == 4 { 0 } else { proxy.revision + 1 };
        proxy.name = format!("stale {}", proxy.id);
    }
    assert!(db.save_vpn_proxy_profiles(account.id, stale).is_err());
    // So does naming one proxy twice.
    let twice = vec![batch[0].clone(), batch[0].clone()];
    assert!(db.save_vpn_proxy_profiles(account.id, twice).is_err());
    let names = |db: &Database| {
        db.list_proxy_profiles()
            .unwrap()
            .into_iter()
            .map(|p| p.name)
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&db), ["batch 1", "batch 2", "batch 3", "batch 4"]);
    // A plain save of a linked proxy keeps its link.
    let mut plain = saved[2].clone();
    plain.revision = 2;
    plain.name = "renamed".into();
    db.save_proxy_profile(&plain).unwrap();
    assert_eq!(linked(&db), all_linked);
    assert!(
        db.replace_vpn_servers(account.id, &list[1..], 4_000)
            .unwrap()
    );
    assert_eq!(db.vpn_proxy_links(None).unwrap()[0].server_name, None);
    assert_eq!(
        db.vpn_servers_at(account.id, &["192.0.2.2".into(), "192.0.2.1".into()])
            .unwrap()
            .len(),
        1
    );

    // A linked proxy that is in use leaves with its link, and its replacement
    // takes its place on the route and in the pool.
    let mut spare = proxy_from_server(5, "spare".into(), &list[4], &tunnel(), &DEFAULTS);
    spare.revision = 1;
    db.save_vpn_proxy_profiles(account.id, vec![(spare, list[4].endpoint())])
        .unwrap();
    db.create_proxy_pool(&ProxyPool {
        id: 0,
        name: "Exits".into(),
        kind: ProxyKind::WireGuard,
        member_ids: vec![5],
        enabled: true,
    })
    .unwrap();
    let through = |id| RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id }],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    };
    db.save_proxy_routing_policy(Consumer::Outbound, &through(5))
        .unwrap();
    db.remove_proxy_profile(5, ProxyRemoval::Replaced(2))
        .unwrap();
    assert_eq!(linked(&db), all_linked);
    assert_eq!(
        db.proxy_routing_policy(Consumer::Outbound).unwrap().legs,
        through(2).legs
    );
    assert_eq!(db.list_proxy_pools().unwrap()[0].member_ids, [2]);

    // A rejected session is marked once; unlinking keeps the proxy.
    db.mark_vpn_account_needs_sign_in(account.id).unwrap();
    assert_eq!(
        db.vpn_account(account.id).unwrap().unwrap().state,
        VpnAccountState::NeedsSignIn
    );
    assert!(!db.any_linked_vpn_account().unwrap());
    db.delete_vpn_account(account.id).unwrap();
    assert_eq!(db.vpn_account(account.id).unwrap(), None);
    assert_eq!(db.count_vpn_servers(account.id, &all).unwrap(), 0);
    assert!(db.vpn_proxy_links(None).unwrap().is_empty());
    let proxies: Vec<ProxyProfile> = db.list_proxy_profiles().unwrap();
    assert_eq!(proxies.len(), 4);
    // Saving against an account that is gone is refused, and saves nothing.
    let mut late = proxy_from_server(2, "late".into(), &list[1], &tunnel(), &DEFAULTS);
    late.revision = 1;
    assert!(
        db.save_vpn_proxy_profiles(account.id, vec![(late, list[1].endpoint())])
            .is_err()
    );
    assert_eq!(db.list_proxy_profiles().unwrap().len(), 4);
}

const DEFAULTS: WireGuardDefaults = WireGuardDefaults {
    port: 51820,
    tunnel_addresses: &[],
    dns_servers: &[],
};

#[test]
fn accounts_and_servers_on_sqlite() {
    let db = sqlite();
    run(&db, exercise);
}

// The DNS servers a proxy's last key came with are kept with its row: a
// linked save stores them, a plain one leaves them, and unlinking clears
// them. Text no save wrote reads as not known, and the proxy still reads.
fn registered_dns(db: Database) {
    let account = db
        .insert_vpn_account(
            BuiltinProvider::ProtonVpn,
            "Home",
            None,
            Some(&tunnel()),
            0,
            1_000,
        )
        .unwrap();
    let server = server("192.0.2.1", "S#00", "Sweden", "Stockholm");
    let stored = |db: &Database| {
        let [profile] = db.list_proxy_profiles().unwrap().try_into().unwrap();
        profile.registered_dns_servers
    };
    let mut profile = proxy_from_server(1, "one".into(), &server, &tunnel(), &DEFAULTS);
    for known in [
        None,
        Some(vec![]),
        Some(vec![
            "10.0.0.243".parse().unwrap(),
            "fd00::1".parse().unwrap(),
        ]),
    ] {
        profile.registered_dns_servers.clone_from(&known);
        db.save_vpn_proxy_profiles(account.id, vec![(profile.clone(), server.endpoint())])
            .unwrap();
        assert_eq!(stored(&db), known);
        profile.revision += 1;
    }
    let known = profile.registered_dns_servers.take();
    db.save_proxy_profile(&profile).unwrap();
    assert_eq!(stored(&db), known);

    let write = |text: String| {
        let store = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::execute(
                store.write_exec(),
                "UPDATE proxy_profiles SET registered_dns_servers = {}",
                &[SqlArg::Text(text)],
            )
            .await
        })
        .unwrap();
    };
    for unreadable in [
        "garbage".to_owned(),
        "10.0.0.243,".to_owned(),
        "10.0.0.243,resolver.invalid".to_owned(),
        vec!["10.0.0.243"; crate::proxies::MAX_DNS_SERVERS + 1].join(","),
    ] {
        write(unreadable.clone());
        assert_eq!(stored(&db), None, "{unreadable}");
    }
    write("10.0.0.243".into());
    assert!(stored(&db).is_some());
    db.delete_vpn_account(account.id).unwrap();
    assert_eq!(stored(&db), None);
}

#[test]
fn registered_dns_on_sqlite() {
    let db = sqlite();
    run(&db, registered_dns);
}

#[tokio::test(flavor = "multi_thread")]
async fn registered_dns_on_postgres() {
    let Some((db, admin, schema)) = postgres("registered_dns").await else {
        eprintln!("skipping; WEAVER_TEST_POSTGRES_URL is not set");
        return;
    };
    tokio::task::spawn_blocking(move || registered_dns(db))
        .await
        .unwrap();
    drop_schema(admin, schema).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn accounts_and_servers_on_postgres() {
    let Some((db, admin, schema)) = postgres("store").await else {
        eprintln!("skipping; WEAVER_TEST_POSTGRES_URL is not set");
        return;
    };
    tokio::task::spawn_blocking(move || exercise(db))
        .await
        .unwrap();
    drop_schema(admin, schema).await;
}

// A list past one statement's binds is written in chunks, and read back
// whole.
#[test]
fn a_long_list_is_written_in_chunks() {
    let db = sqlite();
    run(&db, |db| {
        let account = db
            .insert_vpn_account(
                BuiltinProvider::Mullvad,
                "Many",
                None,
                Some(&tunnel()),
                0,
                1,
            )
            .unwrap();
        let list: Vec<ProviderServer> = (0..5_000u32)
            .map(|n| {
                let mut row = server(
                    &format!("10.{}.{}.{}", n / 65_536, (n / 256) % 256, n % 256),
                    &format!("N{n:05}"),
                    "Sweden",
                    "Malmo",
                );
                row.categories = vec!["A".into()];
                row
            })
            .collect();
        assert!(db.replace_vpn_servers(account.id, &list, 2).unwrap());
        let all = ServerFilter::default();
        assert_eq!(db.count_vpn_servers(account.id, &all).unwrap(), 5_000);
        let endpoints: Vec<String> = list.iter().map(ProviderServer::endpoint).collect();
        assert_eq!(
            db.vpn_servers_at(account.id, &endpoints).unwrap().len(),
            5_000
        );
        // A provider without a sign-in keeps no session, and stays linked.
        assert_eq!(db.vpn_account_session(account.id).unwrap(), None);
        assert_eq!(
            db.vpn_account(account.id).unwrap().unwrap().state,
            VpnAccountState::Linked
        );
    });
}

// A linked account's session and tunnel are encrypted state of their own:
// with nothing else stored they still call for the instance key, and only
// the key that sealed them passes.
#[test]
fn a_linked_account_alone_needs_the_key_that_sealed_it() {
    use crate::operations::recovery::credentials::StoredCredentialQueries;

    for session in [
        None,
        Some(SessionBlob {
            format: SessionFormat::ProtonVpnV1,
            data: serde_json::json!({ "token": "t" }),
        }),
    ] {
        let mut db = Database::open_in_memory().unwrap();
        let key = EncryptionKey::generate();
        assert!(!db.has_encrypted_credentials().unwrap());
        db.validate_encrypted_credentials(&EncryptionKey::generate())
            .unwrap();
        db.set_encryption_key(key.clone());
        run(&db, move |db| {
            db.insert_vpn_account(
                BuiltinProvider::ProtonVpn,
                "Home",
                session.as_ref(),
                Some(&tunnel()),
                0,
                1,
            )
            .unwrap();
            assert!(db.has_encrypted_credentials().unwrap());
            db.validate_encrypted_credentials(&key).unwrap();
            assert!(
                db.validate_encrypted_credentials(&EncryptionKey::generate())
                    .is_err()
            );
        });
    }
}

// An account whose stored provider is none this build has is refused when
// asked for, and left out of the list beside one that is known.
#[test]
fn an_account_of_an_unknown_provider_is_refused() {
    let db = sqlite();
    run(&db, |db| {
        let known = db
            .insert_vpn_account(
                BuiltinProvider::Mullvad,
                "known",
                None,
                Some(&tunnel()),
                0,
                1,
            )
            .unwrap();
        let other = db
            .insert_vpn_account(
                BuiltinProvider::Mullvad,
                "other",
                None,
                Some(&tunnel()),
                0,
                1,
            )
            .unwrap();
        let store = db.datastore();
        let id = i64::from(other.id);
        db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
                Box::pin(async move {
                    tx.execute(
                        "UPDATE vpn_provider_accounts SET provider = 'gone' WHERE id = {}",
                        &[SqlArg::I64(id)],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })
        .unwrap();
        assert!(db.vpn_account(other.id).is_err());
        let listed = db.list_vpn_accounts().unwrap();
        assert_eq!(
            listed.iter().map(|account| account.id).collect::<Vec<_>>(),
            [known.id]
        );
    });
}

#[test]
fn the_account_limit_holds() {
    let db = sqlite();
    run(&db, |db| {
        for n in 0..MAX_VPN_ACCOUNTS {
            db.insert_vpn_account(
                BuiltinProvider::Mullvad,
                &format!("A{n}"),
                None,
                Some(&tunnel()),
                0,
                1,
            )
            .unwrap();
        }
        let refused = db.insert_vpn_account(
            BuiltinProvider::Mullvad,
            "one more",
            None,
            Some(&tunnel()),
            0,
            1,
        );
        assert!(refused.is_err());
        assert_eq!(db.list_vpn_accounts().unwrap().len(), MAX_VPN_ACCOUNTS);
    });
}

// A provider's answer to a POST whose body comes after its headers is read
// whole: the route carries the connection until the body is in.
#[tokio::test]
async fn a_posted_requests_answer_is_read_while_its_route_carries_it() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (head_sent, head_was_sent) = tokio::sync::oneshot::channel();
    let (send_rest, rest_wanted) = tokio::sync::oneshot::channel::<()>();
    let origin = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"{\"ask\":1}") {
            let mut buf = [0u8; 1024];
            let read = stream.read(&mut buf).await.unwrap();
            assert_ne!(read, 0, "the request ended early");
            request.extend_from_slice(&buf[..read]);
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nhello")
            .await
            .unwrap();
        stream.flush().await.unwrap();
        head_sent.send(()).unwrap();
        rest_wanted.await.unwrap();
        // The route's end of the connection may be gone already.
        let _ = stream.write_all(b"world").await;
        let _ = stream.flush().await;
        request
    });

    let runtime = crate::proxies::ProxyRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let url = reqwest::Url::parse(&format!("http://{addr}/sign-in")).unwrap();
    let method = ProviderMethod::PostJson(b"{\"ask\":1}".to_vec());
    let headers = [("x-test", "yes".to_owned())];
    let (head_taken, head_was_taken) = tokio::sync::oneshot::channel();
    let answer = weaver_server_net_runtime::vpn_providers::routed_post_seen(
        &runtime,
        "TEST",
        &url,
        &method,
        &headers,
        1024,
        reqwest::Client::builder,
        move || head_taken.send(()).unwrap(),
    );
    let release = async {
        head_was_sent.await.unwrap();
        // The client has the headers in, and has not read the body, before
        // the rest is sent.
        head_was_taken.await.unwrap();
        send_rest.send(()).unwrap();
    };
    let (answer, ()) = tokio::join!(answer, release);
    assert_eq!(
        answer,
        Ok(ProviderResponse {
            status: 200,
            body: b"helloworld".to_vec(),
        })
    );
    let request = String::from_utf8(origin.await.unwrap()).unwrap();
    assert!(
        request.starts_with("POST /sign-in HTTP/1.1\r\n"),
        "{request}"
    );
    assert!(request.contains("x-test: yes\r\n"), "{request}");
    assert!(
        request.contains("content-type: application/json\r\n"),
        "{request}"
    );
    runtime.stop_all().await;
}
