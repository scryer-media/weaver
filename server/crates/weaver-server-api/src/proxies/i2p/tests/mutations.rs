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
        let failed = schema.execute(save.clone()).await;
        assert_eq!(failed.errors.len(), 1);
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
        assert!(!network.i2p_reload_pending());
        assert!(schema.execute(save).await.errors.is_empty());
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
    assert!(write_result(&runtime, rejected).await.is_err());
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
    assert!(write_result(&runtime, lost).await.is_err());
    assert!(network.i2p_reload_pending());
    let retry = "mutation {saveI2pRouterSettings(input:{listenPort:12004})}";
    assert!(schema.execute(retry).await.errors.is_empty());
    assert_eq!(*reloads.borrow(), 1);
    assert!(!network.i2p_reload_pending());
    runtime.stop_all().await;
}

#[tokio::test]
async fn disconnected_bootstrap_update_finishes_its_refresh_before_the_next_edit() {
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
    tokio::select! {
        result = reached => result.unwrap(),
        response = schema.execute(clear) => panic!("refresh was skipped: {:?}", response.errors),
    }
    assert!(!store.has_https_sources().await.unwrap());
    assert!(runtime.network.i2p_reload_pending());
    resume.send(()).unwrap();
    assert!(schema.execute(clear).await.errors.is_empty());
    assert_eq!(*reloads.borrow(), 1);
    assert!(!runtime.network.i2p_reload_pending());
    runtime.stop_all().await;
}

#[tokio::test]
async fn disconnected_reset_finishes_without_holding_proxy_mutations() {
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
    {
        let request = schema.execute("mutation {resetI2pIdentity}");
        tokio::select! {
            () = writer_gate.until_waiting(1) => {}
            response = request => panic!("reset did not wait for storage: {:?}", response.errors),
        }
    }
    let routes = runtime.mutations.try_lock().unwrap();
    drop(held);
    // The writer permit is returned, but the disconnected task is still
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
