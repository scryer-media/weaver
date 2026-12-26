// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{CallerScope, EmptySubscription, ProxiesMutation, ProxiesQuery, Schema};
use std::sync::Arc;
use weaver_server_core::{
    Database, SchedulerHandle, jobs::handle::SharedPipelineState,
    operations::metrics::PipelineMetrics, proxies::ProxyRuntime,
};
use weaver_server_db::persistence::{encryption::EncryptionKey, sql_runtime::StoreDatastore};

struct Admin {
    schema: Schema<ProxiesQuery, ProxiesMutation, EmptySubscription>,
    runtime: Arc<ProxyRuntime>,
    db: Database,
}

fn admin() -> Admin {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let runtime = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let handle = SchedulerHandle::new(
        tokio::sync::broadcast::channel(1).0,
        SharedPipelineState::new(PipelineMetrics::new(), Vec::new()),
    );
    handle.set_proxy_runtime(runtime.clone());
    let schema = Schema::build(
        ProxiesQuery::default(),
        ProxiesMutation::default(),
        EmptySubscription,
    )
    .data(handle)
    .data(weaver_server_core::i2p_starter::StarterListService::new(
        db.clone(),
        runtime.clone(),
    ))
    .data(CallerScope::Admin)
    .finish()
    .unwrap();
    Admin {
        schema,
        runtime,
        db,
    }
}

// Wait for the router work a change left behind: it holds the mutation
// permit until the refresh after it has finished.
async fn settle(runtime: &ProxyRuntime) {
    drop(runtime.network.lock_i2p_mutations().await.unwrap());
}

fn code(response: &graphql_turbo::Response) -> Option<&graphql_turbo::Value> {
    response.errors.first()?.extensions().get("code")
}

fn reason(response: &graphql_turbo::Response) -> Option<&graphql_turbo::Value> {
    response.errors.first()?.extensions().get("reason")
}

// The status fields a page reads after a change.
async fn pending(
    schema: &Schema<ProxiesQuery, ProxiesMutation, EmptySubscription>,
) -> serde_json::Value {
    let read = schema
        .execute("{i2pRouterStatus {changePending state reason}}")
        .await;
    assert!(read.errors.is_empty(), "{:?}", read.errors);
    serde_json::to_value(&read.data).unwrap()["i2pRouterStatus"].clone()
}

#[tokio::test]
async fn no_signed_list_is_held_before_one_is_fetched() {
    let Admin { schema, .. } = admin();
    let read = schema.execute("{i2pSignedList {release json}}").await;
    assert!(read.errors.is_empty(), "{:?}", read.errors);
    assert_eq!(
        serde_json::to_value(&read.data).unwrap()["i2pSignedList"],
        serde_json::Value::Null
    );
}

#[tokio::test]
async fn resource_limits_distinguish_omitted_pinned_and_automatic_values() {
    let Admin {
        schema, runtime, ..
    } = admin();
    let query = "{i2pRouterSettings {autoMemory autoTcp memoryMib tcpMaxLinks profile {memoryMib tcpMaxLinks workers}}}";
    let first = schema.execute(query).await;
    assert!(first.errors.is_empty(), "{:?}", first.errors);
    let data = serde_json::to_value(&first.data).unwrap();
    let saved = &data["i2pRouterSettings"];
    assert_eq!(saved["autoMemory"], true);
    assert_eq!(saved["autoTcp"], true);
    let links = saved["tcpMaxLinks"].as_u64().unwrap();
    assert_eq!(saved["profile"]["tcpMaxLinks"], links);
    for (fields, pinned) in [
        (format!("tcpMaxLinks:{links}"), true),
        ("memoryMib:64".to_owned(), true),
        ("tcpMaxLinks:null".to_owned(), false),
    ] {
        let save = format!("mutation {{saveI2pRouterSettings(input:{{{fields}}})}}");
        let result = schema.execute(save).await;
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        settle(&runtime).await;
        let read = schema.execute(query).await;
        assert!(read.errors.is_empty(), "{:?}", read.errors);
        let data = serde_json::to_value(&read.data).unwrap();
        let row = &data["i2pRouterSettings"];
        assert_eq!(row["autoTcp"], !pinned);
        if pinned {
            assert_eq!(row["tcpMaxLinks"], links);
        } else {
            assert_eq!(row["autoMemory"], false);
            assert_eq!(row["memoryMib"], 64);
            assert_eq!(row["profile"]["workers"], 1);
            assert_eq!(row["tcpMaxLinks"], row["profile"]["tcpMaxLinks"]);
        }
    }
    runtime.stop_all().await;
}

#[tokio::test]
async fn failed_refresh_recovers_on_identical_edit_different_edit_or_regular_reload() {
    let Admin {
        schema, runtime, ..
    } = admin();
    let network = &runtime.network;
    let store = network.i2p_store().unwrap();
    let reloads = network.reloads();
    for (index, port) in [12001u16, 12002, 12003].into_iter().enumerate() {
        let save = format!("mutation {{saveI2pRouterSettings(input:{{listenPort:{port}}})}}");
        let busy = runtime.begin_reload().unwrap();
        // The save answers before its refresh, which then fails.
        let saved = schema.execute(save.clone()).await;
        assert!(saved.errors.is_empty(), "{:?}", saved.errors);
        settle(&runtime).await;
        assert_eq!(store.settings().await.unwrap().listen_port, Some(port));
        assert!(network.i2p_reload_pending());
        drop(busy);
        match index {
            0 => assert!(schema.execute(save.clone()).await.errors.is_empty()),
            1 => {
                let clear = "mutation {replaceI2pBootstrap(input:{sources:[],signers:[]})}";
                assert!(schema.execute(clear).await.errors.is_empty());
            }
            _ => runtime.reload().await.unwrap(),
        }
        settle(&runtime).await;
        assert!(!network.i2p_reload_pending());
        assert!(schema.execute(save).await.errors.is_empty());
        settle(&runtime).await;
        assert_eq!(*reloads.borrow(), index as u64 + 1);
    }
    runtime.stop_all().await;
}

#[tokio::test]
async fn lost_commit_reply_retires_the_old_state_and_unchanged_save_reconciles() {
    use super::super::write_result;
    use weaver_server_db::persistence::i2p::{I2pFault, Settings};

    let Admin {
        schema, runtime, ..
    } = admin();
    let network = &runtime.network;
    let reloads = network.reloads();
    let rejected = Err::<(), _>(I2pFault::NamesFull);
    let (result, retire) = write_result(&runtime, rejected);
    assert!(result.is_err());
    assert!(retire.is_none());
    assert!(!network.i2p_reload_pending());

    // Model a lost reply after a real durable change. The client sees
    // a storage error, then repeats the very same edit.
    let store = network.i2p_store().unwrap();
    let saved = store
        .save_settings(&Settings {
            listen_port: Some(12004),
            ..Default::default()
        })
        .await;
    saved.unwrap();
    let lost = Err::<(), _>(I2pFault::Storage);
    let (result, retire) = write_result(&runtime, lost);
    assert!(result.is_err());
    retire.expect("a lost reply retires the old state").await;
    assert!(network.i2p_reload_pending());
    let retry = "mutation {saveI2pRouterSettings(input:{listenPort:12004})}";
    assert!(schema.execute(retry).await.errors.is_empty());
    settle(&runtime).await;
    assert_eq!(*reloads.borrow(), 1);
    assert!(!network.i2p_reload_pending());
    runtime.stop_all().await;
}

#[tokio::test]
async fn a_change_answers_before_its_refresh_and_a_second_change_conflicts() {
    use tokio::sync::oneshot;
    use weaver_i2p_router::SourceId;
    use weaver_server_db::persistence::i2p::{Bootstrap, Source, SourceKind};

    let Admin {
        schema, runtime, ..
    } = admin();
    let store = runtime.network.i2p_store().unwrap();
    store
        .accept_with_upload(
            &Bootstrap {
                sources: vec![Source {
                    id: SourceId(0),
                    kind: SourceKind::Https,
                    location: "https://seed.invalid/list".into(),
                    operator: None,
                }],
                ..Default::default()
            },
            Vec::new(),
            None,
        )
        .await
        .unwrap();
    let (read, reached) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    *runtime.pause.lock().unwrap() = Some((read, release));
    let reloads = runtime.network.reloads();
    let clear = "mutation {replaceI2pBootstrap(input:{sources:[],signers:[]})}";
    let first = schema.execute(clear).await;
    assert!(first.errors.is_empty(), "{:?}", first.errors);
    assert!(!store.has_https_sources().await.unwrap());
    // The refresh is held inside the reload, well after the answer.
    reached.await.unwrap();
    assert!(runtime.network.i2p_reload_pending());
    assert_eq!(pending(&schema).await["changePending"], true);
    for second in [clear, "mutation {resetI2pIdentity}"] {
        let refused = schema.execute(second).await;
        assert_eq!(
            code(&refused),
            Some(&graphql_turbo::Value::from("CONFLICT")),
            "{second} {:?}",
            refused.errors
        );
        assert_eq!(
            reason(&refused),
            Some(&graphql_turbo::Value::from("I2P_CHANGE_IN_PROGRESS")),
            "{second} {:?}",
            refused.errors
        );
    }
    resume.send(()).unwrap();
    settle(&runtime).await;
    assert_eq!(*reloads.borrow(), 1);
    assert!(!runtime.network.i2p_reload_pending());
    assert_eq!(pending(&schema).await["changePending"], false);
    assert!(schema.execute(clear).await.errors.is_empty());
    runtime.stop_all().await;
}

#[tokio::test]
async fn reset_answers_before_storage_and_finishes_without_holding_proxy_mutations() {
    let Admin {
        schema,
        runtime,
        db,
    } = admin();
    let StoreDatastore::Sqlite { writer_gate, .. } = db.datastore() else {
        unreachable!()
    };
    let held = writer_gate.lock().await;
    let reloads = runtime.network.reloads();
    // The answer comes while the storage it clears is still locked.
    let answer = schema.execute("mutation {resetI2pIdentity}").await;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    writer_gate.until_waiting(1).await;
    let routes = runtime.mutations.try_lock().unwrap();
    drop(held);
    // The writer permit is returned, but the background task is still
    // waiting to refresh the graph. Shutdown must not overtake it.
    runtime.network.wait_i2p_retired().await;
    let mut stop = std::pin::pin!(runtime.stop_all());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(stop.as_mut().poll(&mut cx).is_pending());
    drop(routes);
    stop.await;
    assert_eq!(*reloads.borrow(), 1);
    assert!(!runtime.network.i2p_reload_pending());
    assert!(runtime.network.lock_i2p_mutations().await.is_none());
}

#[tokio::test]
async fn a_change_during_shutdown_is_refused_as_stopping() {
    let Admin {
        schema, runtime, ..
    } = admin();
    runtime.stop_all().await;
    for change in [
        "mutation {replaceI2pBootstrap(input:{sources:[],signers:[]})}",
        "mutation {resetI2pIdentity}",
    ] {
        let refused = schema.execute(change).await;
        assert_eq!(
            code(&refused),
            Some(&graphql_turbo::Value::from("CONFLICT")),
            "{change} {:?}",
            refused.errors
        );
        assert_eq!(
            reason(&refused),
            Some(&graphql_turbo::Value::from("I2P_STOPPING")),
            "{change} {:?}",
            refused.errors
        );
    }
}

#[tokio::test]
async fn a_reset_is_pending_while_it_runs_and_reports_a_failed_clear() {
    use weaver_server_db::persistence::sql_runtime::SqlRuntime;

    let Admin {
        schema,
        runtime,
        db,
    } = admin();
    let sql = db.datastore();
    let StoreDatastore::Sqlite {
        ref writer_gate, ..
    } = sql
    else {
        unreachable!()
    };
    assert_eq!(pending(&schema).await["changePending"], false);

    // Pending from the answer until the storage it clears is reached.
    let held = writer_gate.lock().await;
    let answer = schema.execute("mutation {resetI2pIdentity}").await;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    writer_gate.until_waiting(1).await;
    assert_eq!(pending(&schema).await["changePending"], true);
    drop(held);
    settle(&runtime).await;
    let done = pending(&schema).await;
    assert_eq!(done["changePending"], false);
    assert_ne!(done["state"], "BLOCKED");

    // A clear that fails ends the change with the router blocked on storage.
    SqlRuntime::execute(
        sql.write_exec(),
        "ALTER TABLE i2p_router RENAME TO i2p_router_held",
        &[],
    )
    .await
    .unwrap();
    let answer = schema.execute("mutation {resetI2pIdentity}").await;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    settle(&runtime).await;
    let failed = pending(&schema).await;
    assert_eq!(failed["changePending"], false);
    assert_eq!(failed["state"], "BLOCKED");
    assert_eq!(failed["reason"], "STORAGE");

    // The same operation, once it succeeds, clears both.
    SqlRuntime::execute(
        sql.write_exec(),
        "ALTER TABLE i2p_router_held RENAME TO i2p_router",
        &[],
    )
    .await
    .unwrap();
    let retry = schema.execute("mutation {resetI2pIdentity}").await;
    assert!(retry.errors.is_empty(), "{:?}", retry.errors);
    settle(&runtime).await;
    let recovered = pending(&schema).await;
    assert_eq!(recovered["changePending"], false);
    assert_ne!(recovered["state"], "BLOCKED");
    runtime.stop_all().await;
}

// The list screen resubmits an edited list as plain URLs. A URL the saved or
// built-in list labels keeps its operator; a new URL has none.
#[tokio::test]
async fn an_edited_list_keeps_the_operators_of_the_sources_it_keeps() {
    use graphql_turbo::{Request, Variables};
    use serde_json::{Value, json};
    use weaver_server_core::i2p_starter::PROPOSED;

    use weaver_server_core::proxies::{
        DnsProfile, DnsProfileKind, DnsTrust, DnsWho, ProxiesDnsPersistenceQueries,
    };

    let Admin {
        schema,
        runtime,
        db,
    } = admin();
    // HTTPS sources need a proxy name profile for the router's lookups.
    let profile = tokio::task::spawn_blocking(move || {
        db.save_dns_profile(
            DnsProfile {
                id: 0,
                name: "Host".into(),
                kind: DnsProfileKind::ProxyName,
                who: DnsWho::System,
                transit: None,
                trust: DnsTrust::AsSent,
                server_list_id: None,
                system_fallback: false,
            },
            true,
        )
    })
    .await
    .unwrap()
    .unwrap();
    runtime.reload().await.unwrap();
    let dns = schema
        .execute(format!(
            "mutation {{saveI2pRouterSettings(input:{{dnsProfileId:{}}})}}",
            profile.id
        ))
        .await;
    assert!(dns.errors.is_empty(), "{:?}", dns.errors);
    settle(&runtime).await;
    let accept = |doc: Value| {
        let schema = &schema;
        async move {
            let text = doc.to_string();
            let preview = schema
                .execute(
                    Request::new("query($t:String!){previewI2pList(json:$t){sha256}}").variables(
                        serde_json::from_value::<Variables>(json!({ "t": text })).unwrap(),
                    ),
                )
                .await;
            assert!(preview.errors.is_empty(), "{:?}", preview.errors);
            let hash =
                serde_json::to_value(&preview.data).unwrap()["previewI2pList"]["sha256"].clone();
            let saved = schema
                .execute(
                    Request::new(
                        "mutation($t:String!,$h:String!){acceptI2pList(json:$t,sha256:$h,trusted:true)}",
                    )
                    .variables(serde_json::from_value::<Variables>(json!({ "t": text, "h": hash })).unwrap()),
                )
                .await;
            assert!(saved.errors.is_empty(), "{:?}", saved.errors);
        }
    };
    let built_in: Value = serde_json::from_str(PROPOSED).unwrap();
    let label = |url: &str| -> Option<String> {
        built_in["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|s| (s["url"] == url).then(|| s["operator"].as_str().unwrap().to_owned()))
    };
    let urls: Vec<String> = built_in["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["url"].as_str().unwrap().to_owned())
        .collect();
    let added = "https://added-seed.invalid/i2pseeds.su3";
    // Remove the first source and add one, as the screen sends it.
    let mut edited: Vec<String> = urls[1..].to_vec();
    edited.push(added.into());
    let mut doc = built_in.clone();
    doc["sources"] = json!(edited);
    accept(doc.clone()).await;
    settle(&runtime).await;
    let store = runtime.network.i2p_store().unwrap();
    let saved = store.bootstrap().await.unwrap().sources;
    let locations: Vec<_> = saved.iter().map(|s| s.location.as_str()).collect();
    assert_eq!(locations, edited);
    for source in &saved[..saved.len() - 1] {
        assert_eq!(
            source.operator,
            label(&source.location),
            "{}",
            source.location
        );
        assert!(source.operator.is_some());
    }
    assert_eq!(saved.last().unwrap().operator, None);
    assert!(!locations.contains(&urls[0].as_str()));

    // A label the saved list holds wins over the built-in one, and a plain
    // resubmission keeps it.
    let mut labelled = doc.clone();
    labelled["sources"][0] = json!({"url": edited[0], "operator": "saved label"});
    accept(labelled).await;
    settle(&runtime).await;
    accept(doc).await;
    settle(&runtime).await;
    let saved = store.bootstrap().await.unwrap().sources;
    assert_eq!(saved[0].operator.as_deref(), Some("saved label"));
    assert_eq!(saved[1].operator, label(&edited[1]));
    assert_eq!(saved.last().unwrap().operator, None);
    runtime.stop_all().await;
}
