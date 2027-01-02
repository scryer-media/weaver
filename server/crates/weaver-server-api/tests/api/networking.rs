// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use crate::common::{TestHarness, assert_has_errors, assert_no_errors, response_data};
use serde_json::json;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::proxies::ProxiesDnsPersistenceQueries;
use weaver_server_core::proxies::ProxiesNetworkPersistenceQueries;
use weaver_server_core::proxies::ProxiesPersistenceQueries;
use weaver_server_core::proxies::ProxyRuntime;
use weaver_server_core::rss::{RssPersistenceQueries, RssQueries};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the frontend dependencies and Playwright runtime"]
async fn networking_browser_against_isolated_graphql() {
    use axum::{Json, Router, routing::post};
    use std::sync::Arc;
    let h = Arc::new(harness().await);
    let response = h.execute(r#"mutation {addServer(input:{host:"news.fixture.invalid",port:119,tls:false,connections:20,active:false}){id}}"#).await;
    assert_no_errors(&response);
    let id = response_data(&response)["addServer"]["id"]
        .as_u64()
        .unwrap() as u32;
    h.handle
        .proxy_runtime()
        .unwrap()
        .network
        .route(
            weaver_server_core::proxies::Consumer::Server(id),
            20,
            std::time::Duration::from_secs(1),
        )
        .unwrap();
    let handler = h.clone();
    let subscriptions = h.clone();
    let app = Router::new().route(
        "/graphql",
        post(move |Json(request): Json<graphql_turbo::Request>| {
            let h = handler.clone();
            async move {
                Json(
                    h.schema
                        .execute(
                            request
                                .data(CallerScope::Local)
                                .data(weaver_server_api_core::auth::CallerIdentity::Local([7; 32])),
                        )
                        .await,
                )
            }
        })
        .get(move |ws: axum::extract::WebSocketUpgrade| {
            use graphql_turbo::futures_util::{SinkExt, StreamExt};
            use graphql_turbo::http::{
                MessageTransport, RequestHead, WebSocketConnection, WebSocketOptions, WsClosed,
                WsFrame, WsMessage,
            };
            let h = subscriptions.clone();
            async move {
                ws.protocols(["graphql-transport-ws"])
                    .on_upgrade(move |socket| async move {
                        let (sender, receiver) = socket.split();
                        let input = receiver.filter_map(|message| async move {
                            match message {
                                Ok(axum::extract::ws::Message::Text(text)) => {
                                    Some(WsFrame::Message(text.into()))
                                }
                                _ => None,
                            }
                        });
                        let mut data = graphql_turbo::Data::default();
                        data.insert(CallerScope::Local);
                        data.insert(weaver_server_api_core::auth::CallerIdentity::Local([7; 32]));
                        let accepted = WebSocketOptions::default()
                            .accept(&RequestHead::new(
                                "GET",
                                "",
                                [("sec-websocket-protocol", "graphql-transport-ws")],
                            ))
                            .unwrap();
                        let transport = MessageTransport::new(
                            input,
                            sender,
                            |mut sender, message| async move {
                                let WsMessage::Text(text) = message else {
                                    return Err(WsClosed);
                                };
                                sender
                                    .send(axum::extract::ws::Message::Text(text.into()))
                                    .await
                                    .map_err(|_| WsClosed)?;
                                Ok(sender)
                            },
                        );
                        WebSocketConnection::new(h.schema.clone(), accepted)
                            .connection_data(data)
                            .serve(transport, &graphql_turbo::runtime::Runtime::tokio())
                            .await;
                    })
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new("node")
            .current_dir(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../apps/weaver-web"),
            )
            .args(["--test", "tests/browser/networking.test.mjs"])
            .env("NETWORKING_FIXTURE_API", format!("http://{address}"))
            .status()
            .unwrap()
    })
    .await
    .unwrap();
    let _ = stop.send(());
    serving.await.unwrap();
    h.handle.proxy_runtime().unwrap().stop_all().await;
    assert!(status.success());
}

async fn harness() -> TestHarness {
    let h = TestHarness::new().await;
    h.handle.set_proxy_runtime(
        ProxyRuntime::new(h.db.clone(), tokio::runtime::Handle::current()).unwrap(),
    );
    h
}

// The one error a refused mutation answers with, as (message, code, params).
// A refusal is worded for the operator: nothing in it reads as a storage fault.
fn refusal(response: &graphql_turbo::Response) -> (String, String, serde_json::Value) {
    assert_eq!(response.errors.len(), 1, "{:?}", response.errors);
    let error = serde_json::to_value(&response.errors[0]).unwrap();
    let message = error["message"].as_str().unwrap().to_owned();
    assert!(
        !message.contains("db error") && !message.contains("database error"),
        "{message}"
    );
    let code = error["extensions"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("no code on: {error}"))
        .to_owned();
    (message, code, error["extensions"]["params"].clone())
}

// A feed to route, and a proxy to route it through.
async fn feed_and_proxy(h: &TestHarness) -> (u64, u64) {
    let result = h.execute(r#"mutation{saveProxyProfile(input:{name:"Gateway",kind:SOCKS5,enabled:false,host:"127.0.0.1",port:1080}){id}}"#).await;
    assert_no_errors(&result);
    let proxy = response_data(&result)["saveProxyProfile"]["id"]
        .as_u64()
        .unwrap();
    let result = h.execute(r#"mutation{addRssFeed(input:{name:"Routed",url:"https://feed.invalid/rss",enabled:false}){id}}"#).await;
    assert_no_errors(&result);
    let feed = response_data(&result)["addRssFeed"]["id"].as_u64().unwrap();
    (feed, proxy)
}

#[tokio::test]
async fn a_route_repeating_a_proxy_is_refused_by_code_in_plain_words() {
    let h = harness().await;
    let (feed, proxy) = feed_and_proxy(&h).await;
    let response = h.execute(&format!("mutation{{saveNetworkRoute(kind:RSS,id:{feed},input:{{legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}},{{proxy:{proxy}}}],directFallback:false}}}}}}]}}){{consumer}}}}")).await;
    let (message, code, params) = refusal(&response);
    assert_eq!(code, "ROUTE_PROXY_REPEATED");
    assert_eq!(
        message,
        "a proxy cannot appear twice in a ladder, including pools and chains"
    );
    assert!(params.is_null(), "{params}");
    // The same refusal reached by saving the feed with that route.
    let response = h.execute(&format!(r#"mutation{{updateRssFeed(id:{feed},input:{{name:"Routed",url:"https://feed.invalid/rss",enabled:false,route:{{legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}},{{proxy:{proxy}}}],directFallback:false}}}}}}]}}}}){{id}}}}"#)).await;
    assert_eq!(refusal(&response).1, "ROUTE_PROXY_REPEATED");
    assert!(h.db.list_proxy_routes().unwrap().is_empty());
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

// A feed is saved only with an address its route can ask: an I2P host over
// http on a route that ends at an I2P proxy, any other host on one that does
// not. A refusal stores nothing.
#[tokio::test]
async fn a_feeds_address_and_its_route_are_saved_only_together() {
    let h = harness().await;
    let result = h
        .execute(
            r#"mutation{saveProxyProfile(input:{name:"router",kind:I2P,enabled:true,host:"127.0.0.1",port:7656}){id}}"#,
        )
        .await;
    assert_no_errors(&result);
    let proxy = response_data(&result)["saveProxyProfile"]["id"]
        .as_u64()
        .unwrap();
    let direct = "{direct:true}".to_owned();
    let i2p = format!("{{ladder:{{rungs:[{{proxy:{proxy}}}],directFallback:false}}}}");
    let input = |url: &str, path: &str| {
        format!(
            r#"input:{{name:"A feed",url:"{url}",enabled:false,route:{{legs:[{{egressId:0,weight:100,path:{path}}}]}}}}"#
        )
    };
    let refused_for = |response: &graphql_turbo::Response| {
        assert_eq!(response.errors.len(), 1, "{:?}", response.errors);
        let error = serde_json::to_value(&response.errors[0]).unwrap();
        let said = |name: &str| error["extensions"][name].clone();
        (said("code"), said("reason"), said("field"))
    };
    let refused = [
        ("http://site.i2p/rss", &direct, "I2P_HOST_OFF_I2P"),
        ("http://feed.invalid/rss", &i2p, "OTHER_HOST_ON_I2P"),
        ("https://site.i2p/rss", &i2p, "HTTPS_ON_I2P"),
    ];
    for (url, path, reason) in &refused {
        let response = h
            .execute(&format!(
                "mutation{{addRssFeed({}){{id}}}}",
                input(url, path)
            ))
            .await;
        assert_eq!(
            refused_for(&response),
            (json!("INVALID_INPUT"), json!(reason), json!("URL")),
            "{url}"
        );
    }
    assert!(h.db.list_rss_feeds().unwrap().is_empty());

    let made = h
        .execute(&format!(
            "mutation{{addRssFeed({}){{id lastFault}}}}",
            input("http://site.i2p/rss", &i2p)
        ))
        .await;
    assert_no_errors(&made);
    let made = response_data(&made)["addRssFeed"].clone();
    assert_eq!(made["lastFault"], json!(null));
    let feed = made["id"].as_u64().unwrap();
    for (url, path, reason) in &refused {
        let response = h
            .execute(&format!(
                "mutation{{updateRssFeed(id:{feed},{}){{id}}}}",
                input(url, path)
            ))
            .await;
        assert_eq!(refused_for(&response).1, json!(reason), "{url}");
    }
    // An edit that gives no route is held to the one the feed has.
    let kept = |url: &str| {
        format!(
            r#"mutation{{updateRssFeed(id:{feed},input:{{name:"A feed",url:"{url}",enabled:false}}){{id}}}}"#
        )
    };
    let response = h.execute(&kept("http://feed.invalid/rss")).await;
    assert_eq!(refused_for(&response).1, json!("OTHER_HOST_ON_I2P"));
    assert_no_errors(&h.execute(&kept("http://other.i2p/rss")).await);
    let stored = || h.db.get_rss_feed(feed as u32).unwrap().unwrap().url;
    assert_eq!(stored(), "http://other.i2p/rss");
    // The address and the route move off I2P in one save.
    assert_no_errors(
        &h.execute(&format!(
            "mutation{{updateRssFeed(id:{feed},{}){{id}}}}",
            input("https://feed.invalid/rss", &direct)
        ))
        .await,
    );
    assert_eq!(stored(), "https://feed.invalid/rss");

    // The cause a poll stored is given by its code.
    h.db.record_rss_poll_failure(
        feed as u32,
        10,
        "not fetched",
        weaver_server_core::rss::FeedFetchFault::I2pHostOffI2p,
    )
    .unwrap();
    let shown = h.execute("{rssFeeds{lastError lastFault}}").await;
    assert_no_errors(&shown);
    assert_eq!(
        response_data(&shown)["rssFeeds"],
        json!([{"lastError": "not fetched", "lastFault": "I2P_HOST_OFF_I2P"}])
    );
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn a_misshapen_route_is_refused_by_code_before_it_reaches_storage() {
    let h = harness().await;
    let (feed, _) = feed_and_proxy(&h).await;
    for (legs, code, sentence) in [
        (
            "{egressId:0,weight:60,path:{direct:true}},{egressId:0,weight:30,path:{direct:true}}",
            "ROUTE_LEG_WEIGHT_SUM",
            "leg weights must sum to exactly 100",
        ),
        (
            "{egressId:0,weight:100,path:{ladder:{rungs:[],directFallback:true}}}",
            "ROUTE_LADDER_RUNG_COUNT",
            "a ladder requires between one and eight rungs",
        ),
        (
            "{egressId:0,weight:100,path:{ladder:{rungs:[{chain:[1]}],directFallback:false}}}",
            "ROUTE_CHAIN_LENGTH",
            "a chain requires two or three proxies",
        ),
        (
            "{egressId:0,weight:100,path:{direct:false}}",
            "ROUTE_DIRECT_PATH_FALSE",
            "a direct path must be true",
        ),
    ] {
        let response = h
            .execute(&format!(
                "mutation{{saveNetworkRoute(kind:RSS,id:{feed},input:{{legs:[{legs}]}}){{consumer}}}}"
            ))
            .await;
        let (message, refused, _) = refusal(&response);
        assert_eq!((refused.as_str(), message.as_str()), (code, sentence));
    }
    assert!(h.db.list_proxy_routes().unwrap().is_empty());
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn egress_and_pool_refusals_carry_their_codes() {
    let h = harness().await;
    let (feed, proxy) = feed_and_proxy(&h).await;
    for (mutation, code) in [
        (
            "deleteEgressInterface(id:0)".to_owned(),
            "EGRESS_SYSTEM_UNDELETABLE",
        ),
        (
            r#"updateEgressInterface(id:0,input:{name:"Renamed",bindingKind:SYSTEM}){id}"#
                .to_owned(),
            "EGRESS_SYSTEM_IMMUTABLE",
        ),
        (
            r#"updateEgressInterface(id:999,input:{name:"Gone",bindingKind:SOURCE_ADDRESS,sourceAddress:"127.0.0.1"}){id}"#
                .to_owned(),
            "EGRESS_NOT_FOUND",
        ),
        (
            r#"createEgressInterface(input:{name:"No address",bindingKind:SOURCE_ADDRESS}){id}"#
                .to_owned(),
            "EGRESS_SOURCE_ADDRESS_REQUIRED",
        ),
        (
            r#"setEgressQuota(id:0,input:{uploadSoftBytes:2,uploadHardBytes:1}){id}"#.to_owned(),
            "EGRESS_QUOTA_SOFT_ABOVE_HARD",
        ),
        (
            r#"setEgressQuota(id:999,input:{}){id}"#.to_owned(),
            "EGRESS_NOT_FOUND",
        ),
        (
            "resetEgressDownloadQuotaUsage(id:999){id}".to_owned(),
            "EGRESS_NOT_FOUND",
        ),
        (
            format!(
                r#"createProxyPool(input:{{name:"Crowded",kind:SOCKS5,memberIds:[{}]}}){{id}}"#,
                vec![proxy.to_string(); 17].join(",")
            ),
            "POOL_MEMBER_COUNT",
        ),
        (
            format!(r#"createProxyPool(input:{{name:"Twice",kind:SOCKS5,memberIds:[{proxy},{proxy}]}}){{id}}"#),
            "POOL_PROXY_REPEATED",
        ),
        (
            format!(r#"updateProxyPool(id:999,input:{{name:"Gone",kind:SOCKS5,memberIds:[{proxy},{proxy}]}}){{id}}"#),
            "POOL_NOT_FOUND",
        ),
    ] {
        let response = h.execute(&format!("mutation{{{mutation}}}")).await;
        assert_eq!(refusal(&response).1, code, "{mutation}");
    }
    // A proxy a feed routes through is in use.
    assert_no_errors(&h.execute(&format!("mutation{{saveNetworkRoute(kind:RSS,id:{feed},input:{{legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}}],directFallback:false}}}}}}]}}){{consumer}}}}")).await);
    let response = h
        .execute(&format!("mutation{{deleteProxyProfile(id:{proxy})}}"))
        .await;
    let (message, code, _) = refusal(&response);
    assert_eq!(code, "PROXY_IN_USE");
    assert_eq!(
        message,
        format!("proxy is used by RSS feed {feed}; replace it there or take it out first")
    );
    // A pool saves empty, but no route can name it until it has a member.
    let response = h
        .execute(r#"mutation{createProxyPool(input:{name:"Empty",kind:SOCKS5,memberIds:[]}){id}}"#)
        .await;
    assert_no_errors(&response);
    let pool = response_data(&response)["createProxyPool"]["id"]
        .as_u64()
        .unwrap();
    let response = h.execute(&format!("mutation{{saveNetworkRoute(kind:RSS,id:{feed},input:{{legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{pool:{pool}}}],directFallback:false}}}}}}]}}){{consumer}}}}")).await;
    let (message, code, _) = refusal(&response);
    assert_eq!(code, "ROUTE_POOL_EMPTY");
    assert_eq!(message, "route references a pool with no members");
    h.handle.proxy_runtime().unwrap().stop_all().await;
}
// A proxy that is in use is deleted once the caller says what becomes of the
// routes on it: the running route moves with the save, still with no direct
// fallback, and a route is never left with no proxy.
#[tokio::test]
async fn a_proxy_in_use_is_deleted_once_its_routes_have_another() {
    use weaver_server_core::proxies::{Consumer, LegPath, Rung};
    let h = harness().await;
    let (feed, proxy) = feed_and_proxy(&h).await;
    assert_no_errors(&h.execute(&format!("mutation{{saveNetworkRoute(kind:RSS,id:{feed},input:{{failover:HOLD,legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}}],directFallback:false}}}}}}]}}){{consumer}}}}")).await);
    let runtime = h.handle.proxy_runtime().unwrap();
    let on = || {
        runtime
            .route(
                Consumer::Rss(feed as u32),
                std::time::Duration::from_secs(30),
            )
            .unwrap()
    };
    let running = on();
    let delete = |more: &str| format!("mutation{{deleteProxyProfile(id:{proxy}{more})}}");
    assert_has_errors(
        &h.execute_as(&delete(",takeOut:true"), CallerScope::Control)
            .await,
    );

    let response = h.execute(&delete(",takeOut:true")).await;
    let (_, code, params) = refusal(&response);
    assert_eq!(code, "PROXY_LAST_ON_ROUTE");
    assert_eq!(params["routes"], serde_json::json!([format!("rss:{feed}")]));
    let response = h.execute(&delete(",takeOut:true,replaceWith:1")).await;
    assert_eq!(refusal(&response).1, "INVALID_INPUT");
    let response = h.execute(&delete(",replaceWith:999")).await;
    assert_eq!(refusal(&response).1, "PROXY_NOT_FOUND");
    assert!(!running.is_revoked());

    let response = h
        .execute(r#"mutation{saveProxyProfile(input:{name:"next",kind:SOCKS5,enabled:true,host:"127.0.0.1",port:1081}){id}}"#)
        .await;
    assert_no_errors(&response);
    let next = response_data(&response)["saveProxyProfile"]["id"]
        .as_u64()
        .unwrap();
    assert_no_errors(&h.execute(&delete(&format!(",replaceWith:{next}"))).await);
    assert!(running.is_revoked());
    assert!(!on().is_revoked());
    let kept =
        h.db.proxy_routing_policy(Consumer::Rss(feed as u32))
            .unwrap();
    assert_eq!(
        kept.legs[0].path,
        LegPath::Ladder {
            rungs: vec![Rung::Proxy { id: next as u32 }],
            direct_fallback: false,
        }
    );
    let profiles = h.db.list_proxy_profiles().unwrap();
    assert!(
        profiles
            .iter()
            .all(|profile| u64::from(profile.id) != proxy)
    );
    runtime.stop_all().await;
}

// A delete that moves routes puts them in force as saving each would: a moved
// posting route has the usenet pools built again, a feed's does not.
#[tokio::test]
async fn a_delete_that_moves_a_posting_route_rebuilds_the_usenet_pools() {
    use weaver_server_core::proxies::{Consumer, RoutingPolicy};
    let h = harness().await;
    let (feed, first) = feed_and_proxy(&h).await;
    let mut proxies = vec![first as u32];
    for name in ["second", "third"] {
        let response = h
            .execute(&format!(r#"mutation{{saveProxyProfile(input:{{name:"{name}",kind:SOCKS5,enabled:false,host:"127.0.0.1",port:1080}}){{id}}}}"#))
            .await;
        assert_no_errors(&response);
        let id = &response_data(&response)["saveProxyProfile"]["id"];
        proxies.push(id.as_u64().unwrap() as u32);
    }
    let over = |proxy: u32| RoutingPolicy {
        proxy_ids: vec![proxy],
        allow_direct: false,
        ..Default::default()
    };
    h.db.save_proxy_routing_policy(Consumer::Rss(feed as u32), &over(proxies[0]))
        .unwrap();
    h.db.save_proxy_routing_policy(Consumer::Post(1), &over(proxies[1]))
        .unwrap();
    let built = || {
        h.handle
            .nntp_runtime_activation()
            .map(|active| active.generation)
    };
    let before = built();
    let delete = |id: u32| {
        format!(
            "mutation{{deleteProxyProfile(id:{id},replaceWith:{})}}",
            proxies[2]
        )
    };

    assert_no_errors(&h.execute(&delete(proxies[0])).await);
    assert_eq!(built(), before);
    assert_no_errors(&h.execute(&delete(proxies[1])).await);
    assert!(built() > before);
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn advanced_route_round_trip_refuses_lossy_legacy_writes_and_preserves_unrelated_edits() {
    let h = harness().await;
    let create = r#"mutation {createEgressInterface(input:{name:"Loopback source",bindingKind:SOURCE_ADDRESS,sourceAddress:"127.0.0.1"}){id}}"#;
    assert_has_errors(&h.execute_as(create, CallerScope::Control).await);
    let response = h.execute(create).await;
    assert_no_errors(&response);
    let egress = response_data(&response)["createEgressInterface"]["id"]
        .as_u64()
        .unwrap();
    let response=h.execute(&format!(r#"mutation {{addRssFeed(input:{{name:"Two paths",url:"https://feed.invalid/rss",enabled:false,route:{{failover:HOLD,legs:[{{egressId:0,weight:60,path:{{direct:true}}}},{{egressId:{egress},weight:40,path:{{direct:true}}}}]}}}}){{id route{{failover legs{{egressId weight path{{kind}}}}}} routing{{proxyIds allowDirect}}}}}}"#)).await;
    assert_no_errors(&response);
    let data = response_data(&response);
    let feed = data["addRssFeed"]["id"].as_u64().unwrap();
    assert_eq!(
        data["addRssFeed"]["route"]["legs"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(data["addRssFeed"]["routing"]["allowDirect"], true);
    assert_has_errors(
        &h.execute(&format!("mutation{{deleteEgressInterface(id:{egress})}}"))
            .await,
    );
    let before =
        h.db.proxy_routing_policy(weaver_server_core::proxies::Consumer::Rss(feed as u32))
            .unwrap();
    assert_has_errors(&h.execute(&format!(r#"mutation{{updateRssFeed(id:{feed},input:{{name:"Must not save",url:"https://feed.invalid/rss",enabled:false,routing:{{proxyIds:[],allowDirect:true}}}}){{id}}}}"#)).await);
    assert_eq!(
        h.db.get_rss_feed(feed as u32).unwrap().unwrap().name,
        "Two paths"
    );
    let response=h.execute(&format!(r#"mutation{{updateRssFeed(id:{feed},input:{{name:"Renamed",url:"https://feed.invalid/rss",enabled:false}}){{route{{failover legs{{weight}}}}}}}}"#)).await;
    assert_no_errors(&response);
    assert_eq!(
        h.db.proxy_routing_policy(weaver_server_core::proxies::Consumer::Rss(feed as u32))
            .unwrap(),
        before
    );
    assert_has_errors(&h.execute(&format!(r#"mutation{{updateRssFeed(id:{feed},input:{{name:"Must not save",url:"https://feed.invalid/rss",routing:{{proxyIds:[],allowDirect:true}},route:{{legs:[{{egressId:0,weight:100,path:{{direct:true}}}}]}}}}){{id}}}}"#)).await);
    let query=h.execute("{egressInterfaces{id name health} platformNetworking{egressBindingKinds} networkFlow{consumers{key id name kind cap route{failover legs{egressId weight}}} legs{consumer state} pools{poolId}}}").await;
    assert_no_errors(&query);
    let graph = response_data(&query);
    let consumer = graph["networkFlow"]["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|consumer| consumer["key"] == format!("rss:{feed}").as_str())
        .unwrap();
    assert_eq!(consumer["name"], "Renamed");
    assert_eq!(consumer["route"]["failover"], "HOLD");
    assert_eq!(consumer["route"]["legs"].as_array().unwrap().len(), 2);
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn route_input_union_and_system_invariants_are_enforced() {
    let h = harness().await;
    for path in [
        "{direct:false}",
        "{direct:true,ladder:{rungs:[],directFallback:false}}",
        "{ladder:{rungs:[],directFallback:true}}",
    ] {
        assert_has_errors(&h.execute(&format!(r#"mutation{{addRssFeed(input:{{name:"Invalid",url:"https://feed.invalid/rss",enabled:false,route:{{legs:[{{egressId:0,weight:100,path:{path}}}]}}}}){{id}}}}"#)).await);
    }
    assert_has_errors(&h.execute("mutation{deleteEgressInterface(id:0)}").await);
    assert_has_errors(&h.execute(r#"mutation{updateEgressInterface(id:0,input:{name:"Renamed",bindingKind:SYSTEM}){id}}"#).await);
    assert_no_errors(&h.execute(r#"mutation{updateEgressInterface(id:0,input:{name:"System",bindingKind:SYSTEM,downloadBps:1024}){id downloadBps}}"#).await);
    assert!(h.db.list_rss_feeds().unwrap().is_empty());
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn pool_route_keeps_member_projection_and_prevents_pool_deletion() {
    let h = harness().await;
    let mut ids = Vec::new();
    for name in ["Primary", "Secondary"] {
        let result=h.execute(&format!(r#"mutation{{saveProxyProfile(input:{{name:"{name}",kind:SOCKS5,enabled:false,host:"127.0.0.1",port:1080}}){{id}}}}"#)).await;
        assert_no_errors(&result);
        ids.push(
            response_data(&result)["saveProxyProfile"]["id"]
                .as_u64()
                .unwrap(),
        );
    }
    let result=h.execute(&format!(r#"mutation{{createProxyPool(input:{{name:"POP pool",kind:SOCKS5,memberIds:[{},{}]}}){{id}}}}"#,ids[0],ids[1])).await;
    assert_no_errors(&result);
    let pool = response_data(&result)["createProxyPool"]["id"]
        .as_u64()
        .unwrap();
    let result=h.execute(&format!(r#"mutation{{addRssFeed(input:{{name:"Pool feed",url:"https://feed.invalid/rss",enabled:false,route:{{legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{pool:{pool}}}],directFallback:false}}}}}}]}}}}){{route{{legs{{path{{rungs{{kind poolId}}}}}}}} routing{{proxyIds allowDirect}}}}}}"#)).await;
    assert_no_errors(&result);
    assert_eq!(
        response_data(&result)["addRssFeed"]["routing"]["proxyIds"],
        serde_json::json!(ids)
    );
    assert_has_errors(
        &h.execute(&format!("mutation{{deleteProxyPool(id:{pool})}}"))
            .await,
    );
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

// The system as its enum, beside the deprecated name Rust gives it.
#[tokio::test]
async fn the_platform_is_an_operating_system_beside_its_deprecated_name() {
    let h = harness().await;
    let result = h
        .execute("{ platformNetworking { platform operatingSystem } }")
        .await;
    assert_no_errors(&result);
    let (platform, system) = if cfg!(target_os = "linux") {
        ("linux", "LINUX")
    } else if cfg!(target_os = "macos") {
        ("macos", "MACOS")
    } else if cfg!(windows) {
        ("windows", "WINDOWS")
    } else {
        (std::env::consts::OS, "UNKNOWN")
    };
    assert_eq!(
        response_data(&result)["platformNetworking"],
        serde_json::json!({ "platform": platform, "operatingSystem": system })
    );
}

#[tokio::test]
async fn topology_queries_and_subscription_require_admin_scope() {
    use graphql_turbo::futures_util::StreamExt;
    let h = harness().await;
    let queries = [
        "{ egressInterfaces { id } }",
        "{ discoverNetworkInterfaces { name } }",
        "{ platformNetworking { egressBindingKinds } }",
        "{ proxyPools { id } }",
        "{ networkRoutes { consumer } }",
        "{ networkFlow { legs { consumer } } }",
    ];
    for scope in [
        CallerScope::Read,
        CallerScope::Control,
        CallerScope::Admin,
        CallerScope::Local,
    ] {
        for query in queries {
            let response = h.execute_as(query, scope).await;
            if matches!(scope, CallerScope::Read | CallerScope::Control) {
                assert!(
                    format!("{:?}", response.errors).contains("FORBIDDEN"),
                    "{query}: {:?}",
                    response.errors
                );
            } else {
                assert_no_errors(&response);
            }
        }
        let request =
            graphql_turbo::Request::new("subscription { networkFlow { legs { consumer } } }")
                .data(scope);
        let response = h.schema.execute_stream(request).next().await.unwrap();
        if matches!(scope, CallerScope::Read | CallerScope::Control) {
            assert!(format!("{:?}", response.errors).contains("FORBIDDEN"));
        } else {
            assert_no_errors(&response);
        }
    }
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test(start_paused = true)]
async fn network_flow_subscription_sends_changes_and_otherwise_a_slow_heartbeat() {
    use graphql_turbo::futures_util::StreamExt;
    let h = harness().await;
    let request =
        graphql_turbo::Request::new("subscription { networkFlow { egresses { id name } } }")
            .data(CallerScope::Admin);
    let mut stream = h.schema.execute_stream(request);
    assert_no_errors(&stream.next().await.unwrap());

    // Nothing changes, so the one-second sampler sends nothing until the
    // heartbeat is due. The clock is paused; the gap is virtual time.
    let sent = tokio::time::Instant::now();
    assert_no_errors(&stream.next().await.unwrap());
    assert!(sent.elapsed() >= std::time::Duration::from_secs(10));

    let create = r#"mutation {createEgressInterface(input:{name:"Second path",bindingKind:SOURCE_ADDRESS,sourceAddress:"127.0.0.1"}){id}}"#;
    assert_no_errors(&h.execute(create).await);
    let response = stream.next().await.unwrap();
    assert_no_errors(&response);
    let egresses = response_data(&response)["networkFlow"]["egresses"].clone();
    assert!(
        egresses
            .as_array()
            .unwrap()
            .iter()
            .any(|egress| egress["name"] == "Second path"),
        "the frame after a change carries it: {egresses}"
    );
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

// Default outbound is listed before anything is saved for it, takes and
// refuses a route as a feed does, and goes back to direct on the direct leg.
#[tokio::test]
async fn default_outbound_is_listed_and_routed_like_a_feed() {
    let h = harness().await;
    let (feed, proxy) = feed_and_proxy(&h).await;
    let outbound = || async {
        let response = h
            .execute("{networkFlow{consumers{key id name kind cap route{legs{egressId weight path{kind directFallback}}}}}}")
            .await;
        assert_no_errors(&response);
        response_data(&response)["networkFlow"]["consumers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|consumer| consumer["key"] == "outbound")
            .cloned()
            .unwrap()
    };
    let listed = outbound().await;
    assert_eq!(
        (
            &listed["id"],
            &listed["name"],
            &listed["kind"],
            &listed["cap"]
        ),
        (
            &serde_json::json!(0),
            &serde_json::json!("Default outbound"),
            &serde_json::json!("OUTBOUND"),
            &serde_json::json!(1)
        )
    );
    assert_eq!(listed["route"]["legs"][0]["path"]["kind"], "DIRECT");
    assert!(h.db.list_proxy_routes().unwrap().is_empty());

    let ladder = format!(
        "{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}}],directFallback:false}}}}}}"
    );
    let response = h
        .execute(&format!(
            "mutation{{saveNetworkRoute(kind:OUTBOUND,id:0,input:{{legs:[{ladder}]}}){{consumer}}}}"
        ))
        .await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["saveNetworkRoute"]["consumer"],
        "outbound"
    );
    let saved =
        h.db.proxy_routing_policy(weaver_server_core::proxies::Consumer::Outbound)
            .unwrap();
    assert_eq!(saved.legs.len(), 1);
    assert_eq!(
        outbound().await["route"]["legs"][0]["path"],
        serde_json::json!({"kind": "LADDER", "directFallback": false})
    );

    // Refused as a feed's route is, and nothing stored changes.
    let repeated = format!(
        "{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}},{{proxy:{proxy}}}],directFallback:false}}}}}}"
    );
    let mut answers = Vec::new();
    for consumer in [format!("RSS,id:{feed}"), "OUTBOUND,id:0".to_owned()] {
        let response = h
            .execute(&format!("mutation{{saveNetworkRoute(kind:{consumer},input:{{legs:[{repeated}]}}){{consumer}}}}"))
            .await;
        let (message, code, _) = refusal(&response);
        answers.push((message, code));
    }
    assert_eq!(answers[0].1, "ROUTE_PROXY_REPEATED");
    assert_eq!(answers[0], answers[1]);
    assert_eq!(
        h.db.proxy_routing_policy(weaver_server_core::proxies::Consumer::Outbound)
            .unwrap(),
        saved
    );

    let response = h
        .execute("mutation{saveNetworkRoute(kind:OUTBOUND,id:0,input:{legs:[{egressId:0,weight:100,path:{direct:true}}]}){consumer}}")
        .await;
    assert_no_errors(&response);
    assert_eq!(
        outbound().await["route"]["legs"][0]["path"]["kind"],
        "DIRECT"
    );
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn route_save_rejects_missing_consumers_without_persisting() {
    let h = harness().await;
    for kind in ["SERVER", "RSS"] {
        let response = h.execute(&format!("mutation {{ saveNetworkRoute(kind:{kind}, id:999, input:{{legs:[{{egressId:0,weight:100,path:{{direct:true}}}}]}}) {{ consumer }} }}")).await;
        let (message, code, _) = refusal(&response);
        assert_eq!(code, "ROUTE_CONSUMER_NOT_FOUND");
        assert_eq!(message, "routing consumer no longer exists");
    }
    assert!(h.db.list_proxy_routes().unwrap().is_empty());
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

// The default torrent route's first leg in the flow, as (open, opening,
// state, bytes per second).
async fn default_torrent_leg(h: &TestHarness) -> (u64, u64, String, u64) {
    let response = h
        .execute("{ networkFlow { legs { consumer position open opening state bytesPerSecond } } }")
        .await;
    assert_no_errors(&response);
    let legs = response_data(&response)["networkFlow"]["legs"].clone();
    let leg = legs
        .as_array()
        .unwrap()
        .iter()
        .find(|leg| leg["consumer"] == "torrent:default" && leg["position"] == 0)
        .unwrap_or_else(|| panic!("no default torrent leg in {legs}"))
        .clone();
    (
        leg["open"].as_u64().unwrap(),
        leg["opening"].as_u64().unwrap(),
        leg["state"].as_str().unwrap().to_owned(),
        leg["bytesPerSecond"].as_u64().unwrap(),
    )
}

// A torrent session on its leg's own sockets dials nothing through the
// route, which has no live counterpart; the leg still shows the session's
// established peers as open, its handshakes as opening, and its bytes, and
// is up while it holds them.
#[tokio::test]
async fn a_torrent_leg_on_its_own_sockets_shows_the_sessions_peers_in_the_flow() {
    use weaver_server_core::proxies::{Consumer, LegTenant, SessionTraffic, TorrentScope};
    struct Holds(SessionTraffic);
    impl LegTenant for Holds {
        fn traffic(&self) -> SessionTraffic {
            self.0
        }
    }
    let h = harness().await;
    let runtime = h.handle.proxy_runtime().unwrap();
    let consumer = Consumer::Torrent(TorrentScope::Default);
    assert_eq!(consumer.key(), "torrent:default");
    assert_eq!(default_torrent_leg(&h).await, (0, 0, "IDLE".into(), 0));

    let tenancy = runtime.network.tenant_torrent(
        consumer,
        0,
        Holds(SessionTraffic {
            open: 3,
            opening: 2,
            bytes_per_second: 4_000_000,
            ..SessionTraffic::default()
        }),
    );
    assert_eq!(
        default_torrent_leg(&h).await,
        (3, 2, "UP".into(), 4_000_000)
    );

    // The session lets the leg go: it is idle again.
    drop(tenancy);
    assert_eq!(default_torrent_leg(&h).await, (0, 0, "IDLE".into(), 0));
    runtime.stop_all().await;
}

// A torrent leg shows the address trackers see its session at, once one
// is known, and nothing once the session lets the leg go.
#[tokio::test]
async fn a_torrent_leg_shows_the_public_address_its_trackers_see() {
    use weaver_server_core::proxies::{Consumer, LegTenant, SessionTraffic, TorrentScope};
    struct Seen(Option<std::net::IpAddr>);
    impl LegTenant for Seen {
        fn traffic(&self) -> SessionTraffic {
            SessionTraffic {
                open: 1,
                ..SessionTraffic::default()
            }
        }
        fn public_address(&self) -> Option<std::net::IpAddr> {
            self.0
        }
    }
    let h = harness().await;
    let runtime = h.handle.proxy_runtime().unwrap();
    let consumer = Consumer::Torrent(TorrentScope::Default);
    let public_address = || async {
        let response = h
            .execute("{ networkFlow { legs { consumer position publicAddress } } }")
            .await;
        assert_no_errors(&response);
        let legs = response_data(&response)["networkFlow"]["legs"].clone();
        legs.as_array()
            .unwrap()
            .iter()
            .find(|leg| leg["consumer"] == "torrent:default" && leg["position"] == 0)
            .unwrap_or_else(|| panic!("no default torrent leg in {legs}"))["publicAddress"]
            .clone()
    };
    assert_eq!(public_address().await, serde_json::Value::Null);

    // One session knows no address yet, another does: the leg shows it.
    let unknown = runtime.network.tenant_torrent(consumer, 0, Seen(None));
    let known = runtime.network.tenant_torrent(
        consumer,
        0,
        Seen(Some(std::net::IpAddr::from([198, 51, 100, 7]))),
    );
    assert_eq!(public_address().await, "198.51.100.7");

    drop((unknown, known));
    assert_eq!(public_address().await, serde_json::Value::Null);
    runtime.stop_all().await;
}

// A leg a torrent session is being built on reads as opening, as the
// session's route and its torrents do, until the build lets it go.
#[tokio::test]
async fn a_torrent_leg_a_session_is_being_built_on_reads_as_opening() {
    use weaver_server_core::proxies::{Consumer, SessionOpening, TorrentScope};
    let h = harness().await;
    let runtime = h.handle.proxy_runtime().unwrap();
    let consumer = Consumer::Torrent(TorrentScope::Default);
    assert_eq!(default_torrent_leg(&h).await, (0, 0, "IDLE".into(), 0));

    let building = runtime.network.tenant_torrent(consumer, 0, SessionOpening);
    assert_eq!(default_torrent_leg(&h).await, (0, 0, "OPENING".into(), 0));

    drop(building);
    assert_eq!(default_torrent_leg(&h).await, (0, 0, "IDLE".into(), 0));
    runtime.stop_all().await;
}

// A leg through a proxy that is disabled has nothing it can carry: it reads
// down with the reason its route reads, not idle, and idle again once the
// proxy is turned back on.
#[tokio::test]
async fn a_leg_through_a_disabled_proxy_reads_down_with_why() {
    let h = harness().await;
    let save = |id: &str, enabled: bool| {
        format!(
            r#"mutation{{saveProxyProfile({id}input:{{name:"Gateway",kind:SOCKS5,enabled:{enabled},host:"127.0.0.1",port:1080}}){{id}}}}"#
        )
    };
    let response = h.execute(&save("", true)).await;
    assert_no_errors(&response);
    let proxy = response_data(&response)["saveProxyProfile"]["id"]
        .as_u64()
        .unwrap();
    assert_no_errors(&h.execute(&format!("mutation{{saveNetworkRoute(kind:TORRENT_DEFAULT,id:0,input:{{legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}}],directFallback:false}}}}}}]}}){{consumer}}}}")).await);
    let leg = || async {
        let response = h
            .execute("{ networkFlow { legs { consumer position state reason reasons { code proxyId } } } }")
            .await;
        assert_no_errors(&response);
        let legs = response_data(&response)["networkFlow"]["legs"].clone();
        let leg = legs
            .as_array()
            .unwrap()
            .iter()
            .find(|leg| leg["consumer"] == "torrent:default" && leg["position"] == 0)
            .unwrap_or_else(|| panic!("no default torrent leg in {legs}"))
            .clone();
        (
            leg["state"].clone(),
            leg["reason"].clone(),
            leg["reasons"].clone(),
        )
    };
    assert_eq!(leg().await.0, "IDLE");

    assert_no_errors(&h.execute(&save(&format!("id:{proxy},"), false)).await);
    assert_eq!(
        leg().await,
        (
            serde_json::json!("DOWN"),
            serde_json::json!(format!("proxy {proxy} is disabled")),
            serde_json::json!([{ "code": "PROXY_DISABLED", "proxyId": proxy }])
        )
    );

    assert_no_errors(&h.execute(&save(&format!("id:{proxy},"), true)).await);
    assert_eq!(leg().await.0, "IDLE");
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

// A tracker rule that routes its torrents itself is listed by its host
// pattern and takes a route of one leg, never two; turned off, it is no
// consumer, and a rule that is gone takes no route.
#[tokio::test]
async fn a_tracker_rule_with_its_own_route_is_listed_and_routed() {
    let h = harness().await;
    let save = |id: &str, route: bool| {
        format!(
            r#"mutation {{ saveTrackerRule({id} input: {{ name: "tracker.test", hostPatterns: ["tracker.test"], torrentRoute: {route} }}) {{ id }} }}"#
        )
    };
    let response = h.execute(&save("", true)).await;
    assert_no_errors(&response);
    let id = response_data(&response)["saveTrackerRule"][0]["id"]
        .as_u64()
        .unwrap();
    let listed = || async {
        let response = h
            .execute("{networkFlow{consumers{key id name kind cap}}}")
            .await;
        assert_no_errors(&response);
        response_data(&response)["networkFlow"]["consumers"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|consumer| consumer["kind"] == "TORRENT_TRACKER")
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        listed().await,
        [serde_json::json!({
            "key": format!("torrent:tracker:{id}"),
            "id": id,
            "name": "tracker.test",
            "kind": "TORRENT_TRACKER",
            "cap": 1,
        })]
    );

    let route = |legs: &str| {
        format!(
            "mutation{{saveNetworkRoute(kind:TORRENT_TRACKER,id:{id},input:{{legs:[{legs}]}}){{consumer legs{{weight}}}}}}"
        )
    };
    let response = h
        .execute(&route(
            "{egressId:0,weight:50,path:{direct:true}},{egressId:0,weight:50,path:{direct:true}}",
        ))
        .await;
    let (_, code, _) = refusal(&response);
    assert_eq!(code, "TORRENT_ROUTE_LEGS");
    let response = h
        .execute(&route("{egressId:0,weight:100,path:{direct:true}}"))
        .await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["saveNetworkRoute"],
        serde_json::json!({
            "consumer": format!("torrent:tracker:{id}"),
            "legs": [{"weight": 100}],
        })
    );

    let response = h.execute(&save(&format!("id: {id},"), false)).await;
    assert_no_errors(&response);
    assert!(listed().await.is_empty());

    let response = h
        .execute(&format!(
            "mutation{{saveNetworkRoute(kind:TORRENT_TRACKER,id:{},input:{{legs:[{{egressId:0,weight:100,path:{{direct:true}}}}]}}){{consumer}}}}",
            id + 1
        ))
        .await;
    let (_, code, _) = refusal(&response);
    assert_eq!(code, "ROUTE_CONSUMER_NOT_FOUND");
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

// A server or a feed made behind a kill switch is kept switched off behind a
// route nothing can take, and a route saved for it under Networking opens it.
#[tokio::test]
async fn kill_switch_keeps_a_new_consumer_blocked_until_it_is_given_a_route() {
    let h = harness().await;
    let shape = "id routing{proxyIds allowDirect} routingStatus{state} route{legs{egressId weight path{kind directFallback rungs{kind}}}}";
    // The interface recognises a kill switch by this leg: a ladder with no rung and no direct fallback.
    let closed = serde_json::json!([{
        "egressId": 0,
        "weight": 100,
        "path": {"kind": "LADDER", "directFallback": false, "rungs": []}
    }]);
    let response = h
        .execute(&format!(
            r#"mutation {{addServer(input:{{host:"news.fixture.invalid",port:563,tls:true,connections:20,active:false,routing:{{proxyIds:[],allowDirect:false}}}}){{active {shape}}}}}"#
        ))
        .await;
    assert_no_errors(&response);
    let server = response_data(&response)["addServer"].clone();
    let response = h
        .execute(&format!(
            r#"mutation {{addRssFeed(input:{{name:"Held feed",url:"https://feed.invalid/rss",enabled:false,routing:{{proxyIds:[],allowDirect:false}}}}){{enabled {shape}}}}}"#
        ))
        .await;
    assert_no_errors(&response);
    let feed = response_data(&response)["addRssFeed"].clone();
    assert_eq!(server["active"], false);
    assert_eq!(feed["enabled"], false);
    for consumer in [&server, &feed] {
        assert_eq!(
            consumer["routing"],
            serde_json::json!({"proxyIds": [], "allowDirect": false})
        );
        assert_eq!(consumer["routingStatus"]["state"], "BLOCKED");
        assert_eq!(consumer["route"]["legs"], closed);
    }

    // The flow draws both, switched off as they are, by the same leg.
    let response = h
        .execute("{networkFlow{legs{consumer egressId weight open path{kind directFallback rungs{kind}}}}}")
        .await;
    assert_no_errors(&response);
    let legs = response_data(&response)["networkFlow"]["legs"]
        .as_array()
        .unwrap()
        .clone();
    for key in [
        format!("server:{}", server["id"]),
        format!("rss:{}", feed["id"]),
    ] {
        let leg = legs.iter().find(|leg| leg["consumer"] == key.as_str());
        assert_eq!(
            leg,
            Some(&serde_json::json!({
                "consumer": key,
                "egressId": 0,
                "weight": 100,
                "open": 0,
                "path": {"kind": "LADDER", "directFallback": false, "rungs": []}
            }))
        );
    }

    // A connection test told of the kill switch finds no way out, where one told nothing goes direct.
    let response = h
        .execute(
            r#"mutation {testConnection(input:{host:"news.fixture.invalid",port:563,tls:true,connections:20,active:false,routing:{proxyIds:[],allowDirect:false}}){success message}}"#,
        )
        .await;
    assert_no_errors(&response);
    let test = &response_data(&response)["testConnection"];
    assert_eq!(test["success"], false);
    assert!(
        test["message"]
            .as_str()
            .unwrap()
            .contains("all rungs are unavailable"),
        "{test}"
    );

    for (kind, id) in [("SERVER", &server["id"]), ("RSS", &feed["id"])] {
        let response = h
            .execute(&format!(
                "mutation {{saveNetworkRoute(kind:{kind},id:{id},input:{{legs:[{{egressId:0,weight:100,path:{{direct:true}}}}]}}){{legs{{path{{kind}}}}}}}}"
            ))
            .await;
        assert_no_errors(&response);
        assert_eq!(
            response_data(&response)["saveNetworkRoute"]["legs"][0]["path"]["kind"],
            "DIRECT"
        );
    }
    let response = h
        .execute("{servers{routing{allowDirect}} rssFeeds{routing{allowDirect}}}")
        .await;
    assert_no_errors(&response);
    let data = response_data(&response);
    assert_eq!(data["servers"][0]["routing"]["allowDirect"], true);
    assert_eq!(data["rssFeeds"][0]["routing"]["allowDirect"], true);
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

async fn quota_harness() -> TestHarness {
    let h = TestHarness::new().await;
    h.handle.set_proxy_runtime(
        ProxyRuntime::with_quota_policy(
            h.db.clone(),
            tokio::runtime::Handle::current(),
            Some(h.server_transfer_policy.clone()),
        )
        .unwrap(),
    );
    h
}

const EGRESS_QUOTA_SHAPE: &str = "id health reason reasons{code message} downloadBps uploadBps quota{downloadBytes uploadSoftBytes uploadTrickleBps uploadHardBytes period resetTimeMinutesLocal weeklyResetWeekday monthlyResetDay} quotaUsage{down{usedBytes remainingBytes state} up{usedBytes remainingBytes state} state}";

#[tokio::test]
async fn egress_rates_and_quota_round_trip_and_an_update_keeps_the_quota() {
    let h = quota_harness().await;
    let response = h
        .execute(&format!(
            r#"mutation {{createEgressInterface(input:{{name:"Metered link",bindingKind:SOURCE_ADDRESS,sourceAddress:"127.0.0.1",downloadBps:0,uploadBps:4096}}){{{EGRESS_QUOTA_SHAPE}}}}}"#
        ))
        .await;
    assert_no_errors(&response);
    let created = response_data(&response)["createEgressInterface"].clone();
    let id = created["id"].as_u64().unwrap();
    assert_eq!(created["downloadBps"], 0);
    assert_eq!(created["uploadBps"], 4096);
    assert_eq!(
        created["quota"],
        serde_json::json!({
            "downloadBytes": null,
            "uploadSoftBytes": null,
            "uploadTrickleBps": 2048,
            "uploadHardBytes": null,
            "period": "ONE_TIME",
            "resetTimeMinutesLocal": 0,
            "weeklyResetWeekday": "MON",
            "monthlyResetDay": 1,
        })
    );

    let response = h
        .execute(&format!(
            r#"mutation {{setEgressQuota(id:{id},input:{{downloadBytes:5000000000,uploadSoftBytes:1000,uploadTrickleBps:512,uploadHardBytes:2000,period:MONTHLY,monthlyResetDay:15,resetTimeMinutesLocal:120}}){{{EGRESS_QUOTA_SHAPE}}}}}"#
        ))
        .await;
    assert_no_errors(&response);
    let quota = response_data(&response)["setEgressQuota"].clone();
    assert_eq!(
        quota["quota"],
        serde_json::json!({
            "downloadBytes": 5_000_000_000u64,
            "uploadSoftBytes": 1000,
            "uploadTrickleBps": 512,
            "uploadHardBytes": 2000,
            "period": "MONTHLY",
            "resetTimeMinutesLocal": 120,
            "weeklyResetWeekday": "MON",
            "monthlyResetDay": 15,
        })
    );
    assert_eq!(
        quota["quotaUsage"],
        serde_json::json!({
            "down": { "usedBytes": 0, "remainingBytes": 5_000_000_000u64, "state": "NORMAL" },
            "up": { "usedBytes": 0, "remainingBytes": 2000, "state": "NORMAL" },
            "state": "NORMAL",
        })
    );

    // An update to the egress keeps the saved quota.
    let response = h
        .execute(&format!(
            r#"mutation {{updateEgressInterface(id:{id},input:{{name:"Metered link renamed",bindingKind:SOURCE_ADDRESS,sourceAddress:"127.0.0.1",downloadBps:2048}}){{name {EGRESS_QUOTA_SHAPE}}}}}"#
        ))
        .await;
    assert_no_errors(&response);
    let updated = response_data(&response)["updateEgressInterface"].clone();
    assert_eq!(updated["name"], "Metered link renamed");
    assert_eq!(updated["downloadBps"], 2048);
    assert_eq!(updated["uploadBps"], serde_json::Value::Null);
    assert_eq!(updated["quota"], quota["quota"]);
    let saved =
        h.db.list_egress_interfaces()
            .unwrap()
            .into_iter()
            .find(|egress| u64::from(egress.id) == id)
            .unwrap();
    assert_eq!(saved.download_bps, Some(2048));
    assert_eq!(saved.quota.download_bytes, Some(5_000_000_000));
    assert_eq!(saved.quota.upload_hard_bytes, Some(2000));

    // Upload past the soft cap trickles; past the hard cap it stops.
    let policy = &h.server_transfer_policy;
    let id = id as u32;
    assert_eq!(
        policy.record_egress_upload(id, 1_000),
        Some(weaver_server_core::bandwidth::QuotaState::Trickle)
    );
    let response = h
        .execute(&format!("{{egressInterfaces{{{EGRESS_QUOTA_SHAPE}}}}}"))
        .await;
    assert_no_errors(&response);
    let egress = response_data(&response)["egressInterfaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|egress| egress["id"] == id)
        .unwrap()
        .clone();
    assert_eq!(
        egress["quotaUsage"]["up"],
        serde_json::json!({ "usedBytes": 1000, "remainingBytes": 1000, "state": "TRICKLE" })
    );
    assert_eq!(egress["quotaUsage"]["state"], "TRICKLE");
    assert_eq!(
        policy.record_egress_upload(id, 1_000),
        Some(weaver_server_core::bandwidth::QuotaState::Stopped)
    );

    // A cleared quota has no caps left.
    let response = h
        .execute(&format!(
            r#"mutation {{setEgressQuota(id:{id},input:{{}}){{quota{{downloadBytes uploadHardBytes}}}}}}"#
        ))
        .await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["setEgressQuota"]["quota"],
        serde_json::json!({ "downloadBytes": null, "uploadHardBytes": null })
    );
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn egress_quota_usage_reports_recorded_bytes_and_a_used_up_quota_takes_the_egress_down() {
    let h = quota_harness().await;
    let response = h
        .execute(r#"mutation {createEgressInterface(input:{name:"Small allowance",bindingKind:SOURCE_ADDRESS,sourceAddress:"127.0.0.1"}){id}}"#)
        .await;
    assert_no_errors(&response);
    let id = response_data(&response)["createEgressInterface"]["id"]
        .as_u64()
        .unwrap() as u32;
    assert_no_errors(
        &h.execute(&format!(
            r#"mutation {{setEgressQuota(id:{id},input:{{downloadBytes:1048576,period:ONE_TIME}}){{id}}}}"#
        ))
        .await,
    );
    let control = h
        .server_transfer_policy
        .egress_transfer_registry()
        .control(weaver_nntp::transfer::StableServerId(id));
    let mut permit = control.try_reserve(700_000).unwrap();
    permit.record_blocking(700_000);
    permit.finish();

    let query = format!("{{egressInterfaces{{{EGRESS_QUOTA_SHAPE}}}}}");
    let response = h.execute(&query).await;
    assert_no_errors(&response);
    let egress = response_data(&response)["egressInterfaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|egress| egress["id"] == id)
        .unwrap()
        .clone();
    assert_eq!(egress["quotaUsage"]["down"]["usedBytes"], 700_000);
    assert_eq!(egress["quotaUsage"]["down"]["remainingBytes"], 348_576);
    assert_eq!(egress["quotaUsage"]["down"]["state"], "NORMAL");
    assert_ne!(egress["reason"], "Quota reached");

    // A body that no longer fits is turned away, and the egress reads Down.
    assert!(control.try_reserve(700_000).is_err());
    let response = h.execute(&query).await;
    assert_no_errors(&response);
    let egress = response_data(&response)["egressInterfaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|egress| egress["id"] == id)
        .unwrap()
        .clone();
    assert_eq!(egress["health"], "DOWN");
    assert_eq!(egress["reason"], "Quota reached");
    assert_eq!(
        egress["reasons"],
        serde_json::json!([{ "code": "QUOTA_REACHED", "message": "Quota reached" }])
    );
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

#[tokio::test]
async fn download_block_names_the_egress_whose_quota_holds_downloads() {
    let h = quota_harness().await;
    h.shared_state
        .set_egress_quota_block(Some(weaver_server_core::EgressQuotaBlock {
            egress_id: 0,
            egress_name: "System".into(),
            used_bytes: 4_000,
            limit_bytes: 4_000,
            remaining_bytes: 0,
            window_starts_at_epoch_ms: Some(1_000.0),
            window_ends_at_epoch_ms: Some(2_000.0),
            timezone: weaver_server_core::local_zone::WindowZone::new(
                Some("UTC".into()),
                &jiff::Timestamp::UNIX_EPOCH.to_zoned_datetime(jiff::tz::TimeZone::UTC),
            ),
        }));
    // A server quota does not displace the egress that holds everything back.
    h.shared_state.set_server_quota_blocked(true);
    let query = "{downloadBlock{kind egressId egressName usedBytes limitBytes remainingBytes windowEndsAtEpochMs timezoneName timezone{name offsetSeconds}}}";
    let response = h.execute(query).await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["downloadBlock"],
        serde_json::json!({
            "kind": "EGRESS_QUOTA",
            "egressId": 0,
            "egressName": "System",
            "usedBytes": 4_000,
            "limitBytes": 4_000,
            "remainingBytes": 0,
            "windowEndsAtEpochMs": 2_000.0,
            "timezoneName": "UTC",
            "timezone": { "name": "UTC", "offsetSeconds": 0 },
        })
    );
    h.shared_state.set_egress_quota_block(None);
    let response = h.execute(query).await;
    assert_no_errors(&response);
    let block = &response_data(&response)["downloadBlock"];
    assert_eq!(block["kind"], "SERVER_QUOTA");
    assert_eq!(block["egressId"], serde_json::Value::Null);
    h.handle.proxy_runtime().unwrap().stop_all().await;
}

fn dns_list(count: usize) -> String {
    (1..=count)
        .map(|n| match n {
            1 => r#"{wire:PLAIN,address:"192.0.2.1"}"#.to_owned(),
            n if n.is_multiple_of(2) => {
                format!(r#"{{wire:TLS,address:"192.0.2.{n}",tlsName:"dns{n}.example"}}"#)
            }
            n => format!(r#"{{wire:HTTPS,address:"",url:"https://192.0.2.{n}/dns-query"}}"#),
        })
        .collect::<Vec<_>>()
        .join(",")
}

const DNS_LIST_SHAPE: &str = "id name servers{wire address tlsName url}";

#[tokio::test]
async fn a_dns_server_list_is_saved_read_in_order_and_refused_without_storing() {
    let h = harness().await;
    // Only the built-in System profile exists until one is saved.
    let response = h
        .execute("{dnsServerLists{id} dnsProfiles{id builtIn who}}")
        .await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["dnsServerLists"],
        serde_json::json!([])
    );
    assert_eq!(
        response_data(&response)["dnsProfiles"],
        serde_json::json!([{"id": 0, "builtIn": true, "who": "SYSTEM"}])
    );

    // Ten servers, the most one list holds, in the order they are asked.
    let save = |id: Option<u64>, servers: String| {
        let id = id.map_or_default(|id| format!("id:{id},"));
        format!(
            r#"mutation{{saveDnsServerList(input:{{{id}name:"Resolvers",servers:[{servers}]}}){{{DNS_LIST_SHAPE}}}}}"#
        )
    };
    let response = h.execute(&save(None, dns_list(10))).await;
    assert_no_errors(&response);
    let saved = response_data(&response)["saveDnsServerList"].clone();
    let id = saved["id"].as_u64().unwrap();
    let servers = saved["servers"].as_array().unwrap();
    assert_eq!(servers.len(), 10);
    assert_eq!(
        servers[0],
        serde_json::json!({"wire": "PLAIN", "address": "192.0.2.1", "tlsName": null, "url": null})
    );
    assert_eq!(servers[1]["tlsName"], "dns2.example");
    assert_eq!(servers[2]["url"], "https://192.0.2.3/dns-query");
    let response = h
        .execute(&format!("{{dnsServerLists{{{DNS_LIST_SHAPE}}}}}"))
        .await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["dnsServerLists"],
        serde_json::json!([saved.clone()])
    );

    // Refused by code, and the stored list is left as it was.
    for (servers, code) in [
        (dns_list(11), "PROXY_DNS_SERVER_COUNT"),
        (String::new(), "PROXY_DNS_SERVERS_REQUIRED"),
        (
            r#"{wire:TLS,address:"192.0.2.2"},{wire:PLAIN,address:"192.0.2.1"}"#.to_owned(),
            "PROXY_DNS_PLAIN_AFTER_ENCRYPTED",
        ),
        (
            r#"{wire:PLAIN,address:"192.0.2.1"},{wire:PLAIN,address:"192.0.2.1:53"}"#.to_owned(),
            "PROXY_DNS_SERVER_DUPLICATE",
        ),
        (
            r#"{wire:PLAIN,address:"dns.example"}"#.to_owned(),
            "PROXY_DNS_SERVER_INVALID",
        ),
    ] {
        let response = h.execute(&save(Some(id), servers.clone())).await;
        assert_eq!(refusal(&response).1, code, "{servers}");
        let [stored] = h.db.list_dns_server_lists().unwrap().try_into().unwrap();
        assert_eq!(stored.servers.len(), 10, "{servers}");
    }

    // An update replaces the servers it lists.
    let response = h.execute(&save(Some(id), dns_list(3))).await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["saveDnsServerList"]["servers"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    h.handle.proxy_runtime().unwrap().stop_all().await;
}
