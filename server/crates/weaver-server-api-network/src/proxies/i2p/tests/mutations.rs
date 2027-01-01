// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::proxies::i2p::I2pSubscription;
use crate::proxies::i2p::site_pass::I2pSitePasses;
use crate::proxies::{ProxiesMutation, ProxiesQuery};
use graphql_turbo::Schema;
use std::sync::Arc;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::{
    Database, SchedulerHandle, jobs::handle::SharedPipelineState,
    operations::metrics::PipelineMetrics, proxies::ProxyRuntime,
};
use weaver_server_db::persistence::i2p::SiteScripts;
use weaver_server_db::persistence::{encryption::EncryptionKey, sql_runtime::StoreDatastore};

struct Admin {
    schema: Schema<ProxiesQuery, ProxiesMutation, I2pSubscription>,
    runtime: Arc<ProxyRuntime>,
    db: Database,
}

fn admin() -> Admin {
    admin_of(Database::open_in_memory().unwrap())
}

fn admin_of(mut db: Database) -> Admin {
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
        I2pSubscription,
    )
    .data(handle)
    .data(db.clone())
    .data(weaver_server_core::update_check::UpdateCheckService::new(
        db.clone(),
        runtime.clone(),
    ))
    .data(CallerScope::Admin)
    .data(I2pSitePasses::default())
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
    schema: &Schema<ProxiesQuery, ProxiesMutation, I2pSubscription>,
) -> serde_json::Value {
    let read = schema
        .execute("{i2pRouterStatus {changePending state reason}}")
        .await;
    assert!(read.errors.is_empty(), "{:?}", read.errors);
    serde_json::to_value(&read.data).unwrap()["i2pRouterStatus"].clone()
}

const LIST: &str = "{i2pStarterList {autoUpdate builtInDisabled builtInRelease release updateFailure ownList sources {kind location origin} signers {name origin}}}";

async fn starter_list(
    schema: &Schema<ProxiesQuery, ProxiesMutation, I2pSubscription>,
) -> serde_json::Value {
    let read = schema.execute(LIST).await;
    assert!(read.errors.is_empty(), "{:?}", read.errors);
    serde_json::to_value(&read.data).unwrap()["i2pStarterList"].clone()
}

fn set_own(list: &serde_json::Value) -> graphql_turbo::Request {
    let variables = serde_json::json!({"json": list.to_string()});
    graphql_turbo::Request::new("mutation($json:String!) {setI2pOwnList(json:$json)}")
        .variables(serde_json::from_value::<graphql_turbo::Variables>(variables).unwrap())
}

fn own_list() -> serde_json::Value {
    use base64::{Engine, engine::general_purpose::STANDARD};
    serde_json::json!({
        "version": 1,
        "sources": ["https://seed.invalid/list"],
        "signers": [{"name": "own", "modulusBase64": STANDARD.encode([129; 512])}],
        "names": [],
    })
}

// The whole of the page: the built-in list from the start, the operator's
// file added to it, the built-in list off, and nothing left.
#[tokio::test]
async fn the_starter_list_in_effect_follows_the_operators_choices() {
    let Admin {
        schema, runtime, ..
    } = admin();
    let fresh = starter_list(&schema).await;
    assert_eq!(fresh["autoUpdate"], false);
    assert_eq!(fresh["builtInDisabled"], false);
    assert_eq!(fresh["release"], fresh["builtInRelease"]);
    assert_eq!(fresh["updateFailure"], serde_json::Value::Null);
    assert_eq!(fresh["ownList"], false);
    let built_in = fresh["sources"].as_array().unwrap().len();
    assert!(built_in > 0);
    assert_eq!(fresh["sources"][0]["origin"], "BUILT_IN");

    let run = |request: graphql_turbo::Request| {
        let (schema, runtime) = (&schema, &runtime);
        async move {
            let done = schema.execute(request).await;
            assert!(done.errors.is_empty(), "{:?}", done.errors);
            settle(runtime).await;
            starter_list(schema).await
        }
    };
    let added = run(set_own(&own_list())).await;
    assert_eq!(added["ownList"], true);
    assert_eq!(added["sources"].as_array().unwrap().len(), built_in + 1);
    assert_eq!(
        added["sources"][0],
        serde_json::json!({
            "kind": "HTTPS", "location": "https://seed.invalid/list", "origin": "OWN"
        })
    );
    let disable = "mutation {saveI2pListSettings(input:{builtInDisabled:true})}";
    let alone = run(disable.into()).await;
    assert_eq!(alone["release"], serde_json::Value::Null);
    assert_eq!(alone["sources"].as_array().unwrap().len(), 1);
    assert_eq!(alone["signers"].as_array().unwrap().len(), 1);
    // A setting left out stays as it was.
    let update = "mutation {saveI2pListSettings(input:{autoUpdate:true})}";
    let updating = run(update.into()).await;
    assert_eq!(updating["autoUpdate"], true);
    assert_eq!(updating["builtInDisabled"], true);
    let none = run("mutation {removeI2pOwnList}".into()).await;
    assert_eq!(none["ownList"], false);
    assert_eq!(none["sources"], serde_json::json!([]));
    assert_eq!(none["signers"], serde_json::json!([]));
    runtime.stop_all().await;
}

#[tokio::test]
async fn a_file_that_is_no_list_is_refused_with_its_reason_and_changes_nothing() {
    let Admin {
        schema, runtime, ..
    } = admin();
    let with = |field: &str, value: serde_json::Value| {
        let mut list = own_list();
        list[field] = value;
        list
    };
    let name = |name: &str| serde_json::json!([{"name": name, "addressBase64": "AAAA"}]);
    for (list, cause) in [
        (serde_json::json!([]), "I2P_LIST_MALFORMED"),
        (with("version", 2.into()), "I2P_LIST_VERSION_UNSUPPORTED"),
        (
            with("signers", serde_json::json!([])),
            "I2P_LIST_INCOMPLETE",
        ),
        (
            with("sources", serde_json::json!(["http://seed.invalid/"])),
            "I2P_LIST_SOURCE_INVALID",
        ),
        (with("names", name("tracker.example")), "I2P_NAME_INVALID"),
        (with("names", name("a.i2p")), "I2P_DESTINATION_INVALID"),
    ] {
        let refused = schema.execute(set_own(&list)).await;
        assert_eq!(
            code(&refused),
            Some(&graphql_turbo::Value::from("INVALID_INPUT")),
            "{list}"
        );
        assert_eq!(
            reason(&refused),
            Some(&graphql_turbo::Value::from(cause)),
            "{list}"
        );
    }
    assert_eq!(starter_list(&schema).await["ownList"], false);
    runtime.stop_all().await;
}

#[tokio::test]
async fn a_router_that_is_not_running_has_no_bound_port_whatever_is_saved() {
    let Admin {
        schema, runtime, ..
    } = admin();
    let save = "mutation {saveI2pRouterSettings(input:{listenPort:12001})}";
    let saved = schema.execute(save).await;
    assert!(saved.errors.is_empty(), "{:?}", saved.errors);
    settle(&runtime).await;
    let read = schema
        .execute("{i2pRouterSettings {listenPort boundPort} i2pRouterStatus {state}}")
        .await;
    assert!(read.errors.is_empty(), "{:?}", read.errors);
    assert_eq!(
        serde_json::to_value(&read.data).unwrap(),
        serde_json::json!({
            "i2pRouterSettings": {"listenPort": 12001, "boundPort": null},
            "i2pRouterStatus": {"state": "OFF"},
        })
    );
    runtime.stop_all().await;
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
                let clear = "mutation {removeI2pOwnList}";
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
        .replace_own_list(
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
    let clear = "mutation {removeI2pOwnList}";
    let first = schema.execute(clear).await;
    assert!(first.errors.is_empty(), "{:?}", first.errors);
    assert!(store.own_list().await.unwrap().sources.is_empty());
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
    for change in ["mutation {removeI2pOwnList}", "mutation {resetI2pIdentity}"] {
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

const BROWSING: &str =
    "{i2pBrowsing {enabled port bind bindChoices username listener bindFault unrouted checkHost}}";

async fn data(
    schema: &Schema<ProxiesQuery, ProxiesMutation, I2pSubscription>,
    document: &str,
    field: &str,
) -> serde_json::Value {
    let read = schema.execute(document).await;
    assert!(read.errors.is_empty(), "{document}: {:?}", read.errors);
    serde_json::to_value(&read.data).unwrap()[field].clone()
}

#[tokio::test]
async fn browsing_is_turned_on_with_a_login_that_is_shown_once() {
    use weaver_server_core::auth::verify_api_key_hash;

    let Admin {
        schema, runtime, ..
    } = admin();
    let fresh = data(&schema, BROWSING, "i2pBrowsing").await;
    assert_eq!(
        fresh,
        serde_json::json!({
            "enabled": false, "port": 4444, "bind": "LOOPBACK",
            "bindChoices": ["LOOPBACK", "ALL_INTERFACES"], "username": null,
            "listener": "OFF", "bindFault": null, "unrouted": "NO_PATH",
            "checkHost": "weaver-i2p-check.invalid",
        })
    );
    let save = |input: &str| {
        let document = format!(
            "mutation {{saveI2pBrowsing(input:{{{input}}}) {{login {{username password}}}}}}"
        );
        let (schema, runtime) = (&schema, &runtime);
        async move {
            let saved = data(schema, &document, "saveI2pBrowsing").await;
            settle(runtime).await;
            saved["login"].clone()
        }
    };
    let store = runtime.network.i2p_browsing_store();
    let browsing = runtime.network.i2p_browsing().clone();
    // A port alone makes no login, and asks for no book.
    assert!(save("port:4567").await.is_null());
    assert!(store.settings().await.unwrap().login.is_none());
    assert!(!browsing.book_updating());

    let made = save("enabled:true,bind:ALL_INTERFACES").await;
    let (username, password) = (
        made["username"].as_str().unwrap(),
        made["password"].as_str().unwrap(),
    );
    assert_eq!(password.len(), 24);
    let kept = store.settings().await.unwrap().login.unwrap();
    assert_eq!(kept.username, username);
    assert!(verify_api_key_hash(password, &kept.password_hash));
    assert!(browsing.book_updating());
    let now = data(&schema, BROWSING, "i2pBrowsing").await;
    assert_eq!(now["enabled"], true);
    assert_eq!(now["port"], 4567);
    assert_eq!(now["bind"], "ALL_INTERFACES");
    assert_eq!(now["username"], username);

    // Off and on again asks for a book, and keeps the login.
    browsing.answered_book(*browsing.book_wanted().borrow());
    assert!(save("enabled:false").await.is_null());
    assert!(!browsing.book_updating());
    assert!(save("enabled:true").await.is_null());
    assert!(browsing.book_updating());
    assert!(store.settings().await.unwrap().login == Some(kept));

    let next = "mutation {newI2pBrowsingPassword {username password}}";
    let next = data(&schema, next, "newI2pBrowsingPassword").await;
    settle(&runtime).await;
    assert_eq!(next["username"], username);
    let kept = store.settings().await.unwrap().login.unwrap();
    assert!(!verify_api_key_hash(password, &kept.password_hash));
    let next = next["password"].as_str().unwrap();
    assert!(verify_api_key_hash(next, &kept.password_hash));

    for port in ["0", "-1", "65536"] {
        let document =
            format!("mutation {{saveI2pBrowsing(input:{{port:{port}}}) {{login {{username}}}}}}");
        let refused = schema.execute(document).await;
        assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()), "{port}");
    }
    assert_eq!(store.settings().await.unwrap().port.get(), 4567);
    runtime.stop_all().await;
}

// A container's loopback is no browser's: it is neither offered nor taken, and
// a stored one is read as what is listened on, and stays stored.
#[tokio::test]
async fn a_container_offers_and_takes_all_interfaces_alone() {
    use weaver_server_core::runtime::environment::DeploymentEnvironment;
    use weaver_server_db::persistence::i2p::BrowsingBind;

    let mut db = Database::open_in_memory().unwrap();
    db.set_deployment(DeploymentEnvironment::Docker);
    let Admin {
        schema, runtime, ..
    } = admin_of(db);
    let store = runtime.network.i2p_browsing_store();
    let read = "{i2pBrowsing {bind bindChoices}}";
    let all = serde_json::json!({"bind": "ALL_INTERFACES", "bindChoices": ["ALL_INTERFACES"]});
    assert_eq!(data(&schema, read, "i2pBrowsing").await, all);
    // The listener runs on these.
    let effective = runtime.network.i2p_browsing_settings().await.unwrap();
    assert_eq!(effective.bind, BrowsingBind::AllInterfaces);

    let save = |input: &str| {
        format!("mutation {{saveI2pBrowsing(input:{{{input}}}) {{login {{username}}}}}}")
    };
    let refused = schema.execute(save("port:4567,bind:LOOPBACK")).await;
    assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()));
    assert_eq!(
        reason(&refused),
        Some(&"I2P_BROWSING_BIND_NOT_OFFERED".into())
    );
    assert_eq!(store.settings().await.unwrap().port.get(), 4444);

    for (input, stored) in [
        ("port:4567", BrowsingBind::Loopback),
        ("bind:ALL_INTERFACES", BrowsingBind::AllInterfaces),
    ] {
        data(&schema, &save(input), "saveI2pBrowsing").await;
        settle(&runtime).await;
        let kept = store.settings().await.unwrap();
        assert_eq!((kept.port.get(), kept.bind), (4567, stored));
        assert_eq!(data(&schema, read, "i2pBrowsing").await, all);
    }
    runtime.stop_all().await;
}

const UPDATE: &str = "mutation {updateI2pAddressBook}";

fn mark(name: &str, favorite: bool) -> String {
    format!("mutation {{setI2pSiteFavorite(name:\"{name}\",favorite:{favorite})}}")
}

const CHOICE: &str = "i2pSiteScriptsChoice";

fn is_marked(host: &str) -> String {
    format!("{{i2pSiteFavorite(host:\"{host}\")}}")
}

fn scripts(host: &str, on: bool) -> String {
    format!("mutation {{setI2pSiteScripts(host:\"{host}\",scripts:{on})}}")
}

fn scripts_of(host: &str) -> String {
    format!("{{i2pSiteScriptsChoice(host:\"{host}\")}}")
}

fn book(after: &str) -> String {
    format!(
        "{{i2pAddressBook(filter:\"site\",first:2{after}) \
         {{items {{name b32 favorite source}} nextAfter release fetchedAt updating updateFailure}}}}"
    )
}

#[tokio::test]
async fn the_address_book_is_paged_and_fetched_only_while_browsing_is_on() {
    use weaver_server_db::persistence::i2p::{
        BookEntry, BookRelease, BrowsingSettings, UnixSeconds,
    };

    let Admin {
        schema, runtime, ..
    } = admin();
    let refused = schema.execute(UPDATE).await;
    assert_eq!(code(&refused), Some(&"CONFLICT".into()));
    assert_eq!(reason(&refused), Some(&"I2P_BROWSING_OFF".into()));
    assert!(!runtime.network.i2p_browsing().book_updating());

    let store = runtime.network.i2p_browsing_store();
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    store.save_settings(&settings).await.unwrap();
    let held = BookRelease {
        release: 7.try_into().unwrap(),
        fetched_at: UnixSeconds(1_800_000_000),
    };
    let entries = ["other.i2p", "site1.i2p", "site2.i2p", "site3.i2p"].map(|name| BookEntry {
        name: name.into(),
        b32: "a".repeat(52),
    });
    store.replace_book(held, entries.into()).await.unwrap();
    let name = |name: &str| {
        serde_json::json!({
            "name": name, "b32": "a".repeat(52), "favorite": false, "source": "BOOK",
        })
    };
    let first = data(&schema, &book(""), "i2pAddressBook").await;
    assert_eq!(
        first,
        serde_json::json!({
            "items": [name("site1.i2p"), name("site2.i2p")], "nextAfter": "site2.i2p",
            "release": 7, "fetchedAt": "2027-01-15T08:00:00Z",
            "updating": false, "updateFailure": null,
        })
    );
    let last = data(&schema, &book(",after:\"site2.i2p\""), "i2pAddressBook").await;
    assert_eq!(last["items"], serde_json::json!([name("site3.i2p")]));
    assert!(last["nextAfter"].is_null());

    // Marked twice is marked, by any spelling of its name, and comes first.
    for name in ["site3.i2p", "SITE3.i2p"] {
        let set = data(&schema, &mark(name, true), "setI2pSiteFavorite").await;
        assert_eq!(set, true);
    }
    let first = data(&schema, &book(""), "i2pAddressBook").await;
    let mut marked = name("site3.i2p");
    marked["favorite"] = true.into();
    assert_eq!(
        first["items"],
        serde_json::json!([marked.clone(), name("site1.i2p")])
    );
    let last = data(&schema, &book(",after:\"site1.i2p\""), "i2pAddressBook").await;
    assert_eq!(last["items"], serde_json::json!([name("site2.i2p")]));
    let alone = data(&schema, &book(",favorites:true"), "i2pAddressBook").await;
    assert_eq!(alone["items"], serde_json::json!([marked]));
    assert!(alone["nextAfter"].is_null());
    for document in [mark("site.example", true), is_marked("site.example")] {
        let refused = schema.execute(document).await;
        assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()));
        assert_eq!(reason(&refused), Some(&"I2P_NAME_INVALID".into()));
    }
    let set = data(&schema, &mark("site3.i2p", false), "setI2pSiteFavorite").await;
    assert_eq!(set, true);
    let first = data(&schema, &book(""), "i2pAddressBook").await;
    assert_eq!(
        first["items"],
        serde_json::json!([name("site1.i2p"), name("site2.i2p")])
    );

    let long = format!(
        "{{i2pAddressBook(filter:\"{}\") {{release}}}}",
        "a".repeat(256)
    );
    let refused = schema.execute(long).await;
    assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()));

    assert_eq!(data(&schema, UPDATE, "updateI2pAddressBook").await, true);
    let browsing = runtime.network.i2p_browsing();
    browsing.note_book(Some(
        weaver_server_core::proxies::i2p_list::Failure::UnknownVersion,
    ));
    let asked = data(&schema, &book(""), "i2pAddressBook").await;
    assert_eq!(asked["updating"], true);
    assert_eq!(asked["updateFailure"], "UNKNOWN_VERSION");
    runtime.stop_all().await;
}

// The statements the database is given that read a site's icon.
struct IconReads;

static ICON_READS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

impl tracing::Subscriber for IconReads {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        use std::fmt::Write;
        struct Line(String);
        impl tracing::field::Visit for Line {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                let _ = write!(self.0, " {field}={value:?}");
            }
        }
        let mut line = Line(String::new());
        event.record(&mut line);
        if line.0.contains("i2p_site_icons") {
            ICON_READS.lock().unwrap().push(line.0);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn a_page_of_sites_has_the_icons_saved_in_one_read() {
    use weaver_server_db::persistence::i2p::{
        BookEntry, BookRelease, BrowsingSettings, SiteIcon, SiteIconKind, UnixSeconds,
    };

    let Admin {
        schema, runtime, ..
    } = admin();
    let store = runtime.network.i2p_browsing_store();
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    store.save_settings(&settings).await.unwrap();
    let held = BookRelease {
        release: 7.try_into().unwrap(),
        fetched_at: UnixSeconds(1_800_000_000),
    };
    let entries = ["a.i2p", "b.i2p", "c.i2p"].map(|name| BookEntry {
        name: name.into(),
        b32: "a".repeat(52),
    });
    store.replace_book(held, entries.into()).await.unwrap();
    for (name, saved) in [("a.i2p", 1_800_000_001), ("c.i2p", 1_800_000_002)] {
        let icon = SiteIcon {
            kind: SiteIconKind::Png,
            bytes: vec![1],
        };
        let save = store.save_site_icon(name, icon, UnixSeconds(saved));
        save.await.unwrap();
    }

    // The database runs on threads of its own.
    tracing::subscriber::set_global_default(IconReads).unwrap();
    let read = "{i2pAddressBook {items {name icon}}}";
    let page = data(&schema, read, "i2pAddressBook").await;
    assert_eq!(
        page["items"],
        serde_json::json!([
            {"name": "a.i2p", "icon": "/i2p/icon/a.i2p?v=1800000001"},
            {"name": "b.i2p", "icon": null},
            {"name": "c.i2p", "icon": "/i2p/icon/c.i2p?v=1800000002"},
        ])
    );
    let reads = std::mem::take(&mut *ICON_READS.lock().unwrap());
    let [read] = reads.as_slice() else {
        panic!("{reads:?}")
    };
    assert!(!read.contains("bytes"), "{read}");
    // It is read for only where it is asked for.
    data(&schema, "{i2pAddressBook {items {name}}}", "i2pAddressBook").await;
    assert!(ICON_READS.lock().unwrap().is_empty());
    runtime.stop_all().await;
}

#[tokio::test]
async fn a_favorite_need_not_be_in_the_address_book() {
    use weaver_server_db::persistence::i2p::BrowsingSettings;

    let Admin {
        schema, runtime, ..
    } = admin();
    let off = schema.execute(is_marked("site.i2p")).await;
    assert_eq!(code(&off), Some(&"CONFLICT".into()));
    assert_eq!(reason(&off), Some(&"I2P_BROWSING_OFF".into()));
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    let store = runtime.network.i2p_browsing_store();
    store.save_settings(&settings).await.unwrap();

    let hash = "b".repeat(52);
    let b32 = format!("{hash}.b32.i2p");
    let by_name = "My_Site.I2P.";
    for host in [&*b32, by_name] {
        let read = is_marked(host);
        assert_eq!(data(&schema, &read, "i2pSiteFavorite").await, false);
        let set = data(&schema, &mark(host, true), "setI2pSiteFavorite").await;
        assert_eq!(set, true);
        assert_eq!(data(&schema, &read, "i2pSiteFavorite").await, true);
    }
    let listed = |after: &str| {
        format!(
            "{{i2pAddressBook(first:1{after}) {{items {{name b32 favorite source}} nextAfter}}}}"
        )
    };
    let first = data(&schema, &listed(""), "i2pAddressBook").await;
    let own = serde_json::json!({
        "items": [{"name": b32, "b32": hash, "favorite": true, "source": "OWN"}],
        "nextAfter": b32,
    });
    assert_eq!(first, own);
    // A page resumes past a b32 name.
    let after = listed(&format!(",after:\"{b32}\""));
    let last = data(&schema, &after, "i2pAddressBook").await;
    let own = serde_json::json!({
        "items": [{"name": "my_site.i2p", "b32": null, "favorite": true, "source": "OWN"}],
        "nextAfter": null,
    });
    assert_eq!(last, own);
    for host in [&*b32, by_name] {
        let set = data(&schema, &mark(host, false), "setI2pSiteFavorite").await;
        assert_eq!(set, true);
        let read = data(&schema, &is_marked(host), "i2pSiteFavorite").await;
        assert_eq!(read, false);
    }
    let none = data(&schema, &listed(""), "i2pAddressBook").await;
    assert_eq!(none["items"], serde_json::json!([]));
    runtime.stop_all().await;
}

#[tokio::test]
async fn a_favorite_past_the_most_is_refused_by_its_reason() {
    use weaver_server_db::persistence::i2p::{
        BookEntry, BookRelease, BrowsingSettings, MAX_SITE_FAVORITES, SetFavorite, UnixSeconds,
    };

    let Admin {
        schema, runtime, ..
    } = admin();
    let store = runtime.network.i2p_browsing_store();
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    store.save_settings(&settings).await.unwrap();
    let held = BookRelease {
        release: 7.try_into().unwrap(),
        fetched_at: UnixSeconds(1_800_000_000),
    };
    let entries: Vec<_> = (0..=MAX_SITE_FAVORITES)
        .map(|n| BookEntry {
            name: format!("site{n}.i2p"),
            b32: "a".repeat(52),
        })
        .collect();
    store.replace_book(held, entries).await.unwrap();
    for n in 0..MAX_SITE_FAVORITES {
        let name = format!("site{n}.i2p");
        let set = store.set_favorite(&name, true, held.fetched_at).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
    }
    let past = format!("site{MAX_SITE_FAVORITES}.i2p");
    let refused = schema.execute(mark(&past, true)).await;
    assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()));
    assert_eq!(reason(&refused), Some(&"I2P_FAVORITES_FULL".into()));
    runtime.stop_all().await;
}

#[tokio::test]
async fn a_build_without_browsing_changes_nothing_and_answers_as_off() {
    use weaver_server_core::settings::model::I2pBrowsing;
    use weaver_server_db::persistence::i2p::BrowsingSettings;

    let mut db = Database::open_in_memory().unwrap();
    db.set_i2p_browsing(I2pBrowsing::LeftOut);
    let Admin {
        schema, runtime, ..
    } = admin_of(db);
    // Stored by a build that had it.
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    let store = runtime.network.i2p_browsing_store();
    store.save_settings(&settings).await.unwrap();
    for document in [
        "mutation {saveI2pBrowsing(input:{enabled:false}) {login {username}}}",
        "mutation {newI2pBrowsingPassword {username}}",
        UPDATE,
        r#"mutation {openI2pSite(host:"x.i2p") {pass}}"#,
        &mark("site1.i2p", true),
        &is_marked("site1.i2p"),
        &scripts("site1.i2p", false),
        &scripts_of("site1.i2p"),
    ] {
        let refused = schema.execute(document).await;
        assert_eq!(code(&refused), Some(&"NOT_IN_BUILD".into()), "{document}");
    }
    assert!(store.settings().await.unwrap() == settings);
    let off = data(&schema, BROWSING, "i2pBrowsing").await;
    assert_eq!(off["enabled"], false);
    let page = data(&schema, &book(""), "i2pAddressBook").await;
    assert_eq!(page["items"], serde_json::json!([]));
    runtime.stop_all().await;
}

#[tokio::test]
async fn a_site_is_opened_by_a_signed_in_browser_while_browsing_is_on() {
    use weaver_server_api_core::auth::CallerIdentity;
    use weaver_server_api_types::auth::types::NetworkRequestSecurityContext;

    let Admin {
        schema, runtime, ..
    } = admin();
    let ask = |identity: CallerIdentity, host: &str| {
        let request = graphql_turbo::Request::new(format!(
            "mutation {{openI2pSite(host:\"{host}\") {{host pass scripts}}}}"
        ))
        .data(identity)
        .data(NetworkRequestSecurityContext {
            peer: None,
            headers: Default::default(),
        });
        let schema = &schema;
        async move { schema.execute(request).await }
    };
    let opened = |response: graphql_turbo::Response| {
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        serde_json::to_value(response.data).unwrap()["openI2pSite"].clone()
    };
    let browser = || CallerIdentity::Jwt([1; 32]);
    let b32 = format!("{}.b32.i2p", "a2b3".repeat(13));

    let off = ask(browser(), "site.i2p").await;
    assert_eq!(code(&off), Some(&"CONFLICT".into()));
    assert_eq!(reason(&off), Some(&"I2P_BROWSING_OFF".into()));
    let off = schema.execute(scripts_of("site.i2p")).await;
    assert_eq!(code(&off), Some(&"CONFLICT".into()));
    assert_eq!(reason(&off), Some(&"I2P_BROWSING_OFF".into()));

    let turn = |on: bool| {
        let document =
            format!("mutation {{saveI2pBrowsing(input:{{enabled:{on}}}) {{login {{username}}}}}}");
        let (schema, runtime) = (&schema, &runtime);
        async move {
            data(schema, &document, "saveI2pBrowsing").await;
            settle(runtime).await;
        }
    };
    turn(true).await;
    // No pass is given before its scripts are chosen, on or off.
    let not_chosen = ask(browser(), "site.i2p").await;
    assert_eq!(code(&not_chosen), Some(&"CONFLICT".into()));
    let not_chosen = reason(&not_chosen);
    assert_eq!(not_chosen, Some(&"I2P_SITE_SCRIPTS_NOT_CHOSEN".into()));
    assert!(!schema.data::<I2pSitePasses>().unwrap().any("site.i2p"));
    for (host, scripts_on) in [("site.i2p", true), (&b32, false)] {
        let of = scripts_of(host);
        assert_eq!(data(&schema, &of, CHOICE).await, "NOT_CHOSEN");
        let set = data(&schema, &scripts(host, scripts_on), "setI2pSiteScripts").await;
        assert_eq!(set, true);
        let chosen = if scripts_on { "ON" } else { "OFF" };
        assert_eq!(data(&schema, &of, CHOICE).await, chosen);
    }
    let first = opened(ask(browser(), "Site.I2P.").await);
    assert_eq!(first["host"], "site.i2p");
    assert_eq!(opened(ask(browser(), "site.i2p").await), first);
    // A site needs no name in the address book: by its b32 address too.
    let book = data(
        &schema,
        "{ i2pAddressBook(first: 1) { items {name} } }",
        "i2pAddressBook",
    )
    .await;
    assert_eq!(book["items"], serde_json::json!([]));
    for spelled in [b32.clone(), b32.to_ascii_uppercase()] {
        let opened = opened(ask(browser(), &spelled).await);
        assert_eq!(opened["host"], b32);
        assert_eq!(opened["scripts"], false);
    }
    let other = opened(ask(CallerIdentity::Jwt([2; 32]), "site.i2p").await);
    assert_ne!(other["pass"], first["pass"]);

    // The page its frame is on, to the session that has the pass alone.
    let page = |identity: CallerIdentity, host: &str| {
        let request = graphql_turbo::Request::new(format!(
            "{{ i2pSitePage(host:\"{host}\") {{at icon transitions}} }}"
        ));
        schema.execute(request.data(identity))
    };
    let at = |response: graphql_turbo::Response| {
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        serde_json::to_value(response.data).unwrap()["i2pSitePage"].clone()
    };
    let none = serde_json::Value::Null;
    let nowhere = serde_json::json!({"at": null, "icon": null, "transitions": 0});
    assert_eq!(at(page(browser(), "site.i2p").await), nowhere);
    let pass = first["pass"].as_str().unwrap();
    let on = |page| {
        let passes = schema.data::<I2pSitePasses>().unwrap();
        passes.set_page(pass, "site.i2p", page);
    };
    let icon = crate::proxies::i2p::site_pass::PageIcon::default();
    icon.note("/i.png");
    on(Some(("/a?b", icon)));
    assert_eq!(
        at(page(browser(), "Site.I2P.").await),
        serde_json::json!({"at": "/a?b", "icon": "/i.png", "transitions": 0})
    );
    assert_eq!(
        at(page(CallerIdentity::Jwt([2; 32]), "site.i2p").await),
        nowhere
    );
    assert_eq!(at(page(browser(), "other.i2p").await), none);
    let refused = page(browser(), "example.org").await;
    assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()));
    let refused = page(CallerIdentity::ApiKey([1; 32]), "site.i2p").await;
    assert_eq!(code(&refused), Some(&"FORBIDDEN".into()));
    on(None);
    assert_eq!(at(page(browser(), "site.i2p").await), nowhere);

    // Each tab has its own, and is one of eight.
    let in_tab = |document: String| {
        let request = graphql_turbo::Request::new(document).data(browser()).data(
            NetworkRequestSecurityContext {
                peer: None,
                headers: Default::default(),
            },
        );
        let schema = &schema;
        async move { schema.execute(request).await }
    };
    let open =
        |tab: i32| format!("mutation {{openI2pSite(host:\"site.i2p\", tab:{tab}) {{pass}}}}");
    let ask_page = |tab: i32| format!("{{i2pSitePage(host:\"site.i2p\", tab:{tab}) {{at}}}}");
    assert_eq!(opened(in_tab(open(0)).await)["pass"], first["pass"]);
    assert_eq!(at(in_tab(ask_page(7)).await), none);
    let seventh = opened(in_tab(open(7)).await)["pass"].clone();
    assert_ne!(seventh, first["pass"]);
    let seventh = seventh.as_str().unwrap();
    schema.data::<I2pSitePasses>().unwrap().set_page(
        seventh,
        "site.i2p",
        Some(("/7", Default::default())),
    );
    assert_eq!(at(in_tab(ask_page(7)).await)["at"], "/7");
    assert_eq!(at(in_tab(ask_page(0)).await)["at"], none);
    for tab in [-1, 8] {
        for refused in [in_tab(open(tab)).await, in_tab(ask_page(tab)).await] {
            assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()), "{tab}");
        }
    }

    // The pages a frame sets out for are told to its session alone, until its
    // pass ends.
    use graphql_turbo::futures_util::FutureExt;
    use tokio_stream::StreamExt;
    let follow = |identity: CallerIdentity, host: &str, tab: i32| {
        let document = format!(
            "subscription {{i2pSiteTransitions(host:\"{host}\", tab:{tab}) {{transitions arrived}}}}"
        );
        let request = graphql_turbo::Request::new(document).data(identity);
        Box::pin(schema.execute_stream(request))
    };
    let told = |response: Option<graphql_turbo::Response>| {
        let response = response.unwrap();
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        serde_json::to_value(response.data).unwrap()["i2pSiteTransitions"]["transitions"].clone()
    };
    let mut mine = follow(browser(), "site.i2p", 0);
    let mut beside = follow(browser(), "site.i2p", 7);
    let mut theirs = follow(CallerIdentity::Jwt([2; 32]), "site.i2p", 0);
    let passes = schema.data::<I2pSitePasses>().unwrap();
    for (quiet, pass) in [
        (&mut mine, pass),
        (&mut beside, seventh),
        (&mut theirs, other["pass"].as_str().unwrap()),
    ] {
        // It follows once it has read that browsing is on.
        while passes.followers(pass) == 0 {
            assert!(quiet.next().now_or_never().is_none());
            tokio::task::yield_now().await;
        }
        assert!(quiet.next().now_or_never().is_none());
    }
    passes.sets_out(pass, "site.i2p", None);
    assert_eq!(told(mine.next().await), 1);
    // Behind by two, it is told the last alone.
    passes.sets_out(pass, "site.i2p", None);
    passes.sets_out(pass, "site.i2p", None);
    assert_eq!(told(mine.next().await), 3);
    assert_eq!(at(page(browser(), "site.i2p").await)["transitions"], 3);
    for quiet in [&mut mine, &mut beside, &mut theirs] {
        assert!(quiet.next().now_or_never().is_none());
    }

    // A page kept for it is marked for its session and tab alone.
    let kept = crate::proxies::i2p::site_pass::KeptPage::pack(
        Default::default(),
        Default::default(),
        b"<p>",
    );
    passes.keep(pass, "site.i2p", "/k?a", kept.unwrap());
    let revisit = |identity: CallerIdentity, host: &str, tab: i32, at: &str| {
        let document =
            format!("mutation {{revisitI2pSitePage(host:\"{host}\", tab:{tab}, at:\"{at}\")}}");
        schema.execute(graphql_turbo::Request::new(document).data(identity))
    };
    for (identity, tab, at, marked) in [
        (browser(), 0, "/k?a", true),
        (browser(), 0, "/k", false),
        (browser(), 7, "/k?a", false),
        (browser(), 1, "/k?a", false),
        (CallerIdentity::Jwt([2; 32]), 0, "/k?a", false),
    ] {
        let response = revisit(identity, "Site.I2P.", tab, at).await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let given = serde_json::to_value(response.data).unwrap();
        assert_eq!(given["revisitI2pSitePage"], marked, "{tab} {at}");
    }
    let long = "a".repeat(2049);
    for (identity, host, tab, at, refusal) in [
        (browser(), "example.org", 0, "/", "INVALID_INPUT"),
        (browser(), "site.i2p", 8, "/", "INVALID_INPUT"),
        (browser(), "site.i2p", 0, long.as_str(), "INVALID_INPUT"),
        (
            CallerIdentity::ApiKey([1; 32]),
            "site.i2p",
            0,
            "/",
            "FORBIDDEN",
        ),
    ] {
        let refused = revisit(identity, host, tab, at).await;
        assert_eq!(code(&refused), Some(&refusal.into()), "{host} {tab}");
    }

    passes.end(pass);
    assert!(mine.next().await.is_none());
    assert!(theirs.next().now_or_never().is_none());
    drop((mine, beside, theirs));
    assert!(follow(browser(), "site.i2p", 0).next().await.is_none());
    for (identity, host, tab, refusal) in [
        (browser(), "example.org", 0, "INVALID_INPUT"),
        (browser(), "site.i2p", 8, "INVALID_INPUT"),
        (CallerIdentity::ApiKey([1; 32]), "site.i2p", 0, "FORBIDDEN"),
    ] {
        let refused = follow(identity, host, tab).next().await.unwrap();
        assert_eq!(code(&refused), Some(&refusal.into()), "{host} {tab}");
    }
    let first = opened(ask(browser(), "site.i2p").await);

    // Asked for in other colours it has another pass, that ends the first.
    let looks_of = |host: &str, colors: &str| {
        let document =
            format!("mutation {{openI2pSite(host:\"{host}\"{colors}) {{host pass scripts}}}}");
        let request = graphql_turbo::Request::new(document).data(browser()).data(
            NetworkRequestSecurityContext {
                peer: None,
                headers: Default::default(),
            },
        );
        schema.execute(request)
    };
    let looks = |colors: &str| looks_of("site.i2p", colors);
    use crate::proxies::i2p::page_look::{I2pColorScheme, I2pSiteColors, PageLook};
    let passes = schema.data::<I2pSitePasses>().unwrap();
    let look = |pass: &serde_json::Value| {
        let held = passes.holder(pass["pass"].as_str().unwrap(), "site.i2p");
        held.map(|(_, _, look)| look)
    };
    let mut last = first;
    assert_eq!(look(&last), Some(PageLook::default()));
    for (asked, colors, scheme) in [
        (
            ", colors:REWRITTEN",
            I2pSiteColors::Rewritten,
            I2pColorScheme::Dark,
        ),
        (
            ", colors:REWRITTEN, scheme:LIGHT",
            I2pSiteColors::Rewritten,
            I2pColorScheme::Light,
        ),
        (
            ", colors:DARK_READER, scheme:LIGHT",
            I2pSiteColors::DarkReader,
            I2pColorScheme::Light,
        ),
        (
            ", colors:SITES, scheme:DARK",
            I2pSiteColors::Sites,
            I2pColorScheme::Dark,
        ),
    ] {
        let next = opened(looks(asked).await);
        assert_ne!(next["pass"], last["pass"], "{asked}");
        assert_eq!(next["scripts"], true, "{asked}");
        assert_eq!(look(&last), None, "{asked}");
        assert_eq!(look(&next), Some(PageLook { colors, scheme }), "{asked}");
        assert_eq!(opened(looks(asked).await), next, "{asked}");
        last = next;
    }
    // The call without them asks for the site's own.
    let first = opened(ask(browser(), "site.i2p").await);
    assert_eq!(first, last);
    // Colours neither choose a site's scripts nor stand in for the choice.
    let off = opened(looks_of(&b32, ", colors:DARK_READER").await);
    assert_eq!(off["scripts"], false);
    let not_chosen = looks_of("new.i2p", ", colors:REWRITTEN").await;
    let not_chosen = reason(&not_chosen);
    assert_eq!(not_chosen, Some(&"I2P_SITE_SCRIPTS_NOT_CHOSEN".into()));
    let refused = looks(", colors:PLAID").await;
    assert!(!refused.errors.is_empty());

    // Its scripts were chosen on. Another choice ends every pass to it; the
    // next is another, that follows.
    let passes = schema.data::<I2pSitePasses>().unwrap();
    let live = |pass: &serde_json::Value| {
        let held = passes.holder(pass["pass"].as_str().unwrap(), "site.i2p");
        held.map(|(_, scripts, _)| scripts)
    };
    assert_eq!(first["scripts"], true);
    let on = Some(SiteScripts::On);
    assert_eq!((live(&first), live(&other)), (on, on));
    let mut last = first.clone();
    for (on, held) in [(false, SiteScripts::Off), (true, SiteScripts::On)] {
        // By any spelling of its host, in the address book or not.
        let set = data(&schema, &scripts("Site.I2P.", on), "setI2pSiteScripts").await;
        assert_eq!(set, true);
        assert_eq!((live(&last), live(&other)), (None, None));
        let next = opened(ask(browser(), "site.i2p").await);
        assert_ne!(next["pass"], last["pass"]);
        assert_eq!(next["scripts"], on);
        assert_eq!(live(&next), Some(held));
        let chosen = data(&schema, &scripts_of("Site.I2P."), CHOICE).await;
        assert_eq!(chosen, if on { "ON" } else { "OFF" });
        assert_eq!(opened(ask(browser(), "site.i2p").await), next);
        last = next;
    }

    for host in [
        "example.org",
        "i2p",
        "a.i2p/x",
        "a..i2p",
        "a b.i2p",
        "a.i2p:80",
        "",
    ] {
        for refused in [
            ask(browser(), host).await,
            schema.execute(scripts(host, false)).await,
            schema.execute(scripts_of(host)).await,
        ] {
            assert_eq!(code(&refused), Some(&"INVALID_INPUT".into()), "{host}");
            assert_eq!(reason(&refused), Some(&"I2P_NAME_INVALID".into()), "{host}");
        }
    }
    for machine in [
        CallerIdentity::ApiKey([1; 32]),
        CallerIdentity::ScriptRun("run".into()),
        CallerIdentity::OauthGrant(1),
    ] {
        let refused = ask(machine, "site.i2p").await;
        assert_eq!(code(&refused), Some(&"FORBIDDEN".into()));
    }

    // Turned off, browsing ends every pass.
    turn(false).await;
    for refused in [
        page(browser(), "site.i2p").await,
        revisit(browser(), "site.i2p", 0, "/").await,
        follow(browser(), "site.i2p", 0).next().await.unwrap(),
    ] {
        assert_eq!(code(&refused), Some(&"CONFLICT".into()));
    }
    turn(true).await;
    // What was chosen is held through that.
    assert_ne!(
        opened(ask(browser(), "site.i2p").await)["pass"],
        last["pass"]
    );
    runtime.stop_all().await;
}
