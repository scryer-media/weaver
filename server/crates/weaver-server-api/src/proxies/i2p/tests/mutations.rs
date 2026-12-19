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
    .data(CallerScope::Admin)
    .finish();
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

fn code(response: &async_graphql::Response) -> Option<&async_graphql::Value> {
    response.errors.first()?.extensions.as_ref()?.get("code")
}

fn reason(response: &async_graphql::Response) -> Option<&async_graphql::Value> {
    response.errors.first()?.extensions.as_ref()?.get("reason")
}

// The status fields a page reads after a change.
async fn pending(
    schema: &Schema<ProxiesQuery, ProxiesMutation, EmptySubscription>,
) -> serde_json::Value {
    let read = schema
        .execute("{i2pRouterStatus {changePending state reason}}")
        .await;
    assert!(read.errors.is_empty(), "{:?}", read.errors);
    read.data.into_json().unwrap()["i2pRouterStatus"].clone()
}

#[tokio::test]
async fn resource_limits_distinguish_omitted_pinned_and_automatic_values() {
    let Admin {
        schema, runtime, ..
    } = admin();
    let query = "{i2pRouterSettings {autoMemory autoTcp memoryMib tcpMaxLinks profile {memoryMib tcpMaxLinks workers}}}";
    let first = schema.execute(query).await;
    assert!(first.errors.is_empty(), "{:?}", first.errors);
    let data = first.data.into_json().unwrap();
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
        let data = read.data.into_json().unwrap();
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
    use std::io;
    use weaver_server_db::persistence::i2p::Settings;

    let Admin {
        schema, runtime, ..
    } = admin();
    let network = &runtime.network;
    let reloads = network.reloads();
    let rejected = Err::<(), _>(io::Error::from(io::ErrorKind::InvalidData));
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
    let lost = Err::<(), _>(io::Error::other("lost commit reply"));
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
        .replace_bootstrap(&Bootstrap {
            sources: vec![Source {
                id: SourceId(0),
                kind: SourceKind::Https,
                location: "https://seed.invalid/list".into(),
                operator: None,
            }],
            ..Default::default()
        })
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
            Some(&async_graphql::Value::from("CONFLICT")),
            "{second} {:?}",
            refused.errors
        );
        assert_eq!(
            reason(&refused),
            Some(&async_graphql::Value::from("I2P_CHANGE_IN_PROGRESS")),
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
            Some(&async_graphql::Value::from("CONFLICT")),
            "{change} {:?}",
            refused.errors
        );
        assert_eq!(
            reason(&refused),
            Some(&async_graphql::Value::from("I2P_STOPPING")),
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
