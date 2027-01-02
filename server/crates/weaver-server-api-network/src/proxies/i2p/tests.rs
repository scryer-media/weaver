// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::super::{ProxiesMutation, ProxiesQuery};
use crate::proxies::i2p::I2pSubscription;
use graphql_turbo::{Request, Schema, Value, Variables};
use serde_json::json;
use tokio_stream::StreamExt;
use weaver_server_core::auth::CallerScope;

#[cfg(target_pointer_width = "64")]
mod mutations;

fn schema() -> Schema<ProxiesQuery, ProxiesMutation, I2pSubscription> {
    Schema::build(
        ProxiesQuery::default(),
        ProxiesMutation::default(),
        I2pSubscription,
    )
    .finish()
    .unwrap()
}

#[tokio::test]
async fn every_router_operation_checks_admin_before_using_the_runtime() {
    let schema = schema();
    for document in [
        "{ i2pRouterSettings { inheritInbound inboundKib outboundKib memoryMib tcpMaxLinks udpMaxLinks maxAddresses socketCeiling ipv4 ipv6 listenPort boundPort reachability publicEndpoint dnsProfileId relay {family sharePercent maxTunnels stopAfterMs} } }",
        "{ i2pRouterStatus {state reason supported outboundOnly sourceIssues {position reason} counters {knownRouters currentRouters tcpLinks udpLinks sentBytes acceptedBytes discardedBytes memory {class highWaterBytes refusals}}} }",
        "{ i2pStarterList { autoUpdate autoUpdateOffered builtInDisabled builtInRelease release updateFailure ownList sources {kind location operator origin} signers {name origin} } }",
        "{ i2pNames(limit:8){items {name addressBase64} more} }",
        "mutation {saveI2pRouterSettings(input:{ipv4:true,relay:{family:IPV4}})}",
        "mutation($input:I2pRouterSettingsInput!) {saveI2pRouterSettings(input:$input)}",
        "mutation {saveI2pListSettings(input:{autoUpdate:true})}",
        r#"mutation {setI2pOwnList(json:"{}")}"#,
        "mutation {removeI2pOwnList}",
        r#"mutation {setI2pName(input:{name:"x.i2p",addressBase64:""})}"#,
        "mutation($input:I2pNameInput!) {setI2pName(input:$input)}",
        r#"mutation {removeI2pName(name:"x.i2p")}"#,
        "{ i2pBrowsing { enabled port bind username listener bindFault unrouted } }",
        "{ i2pAddressBook(first: 1) { items {name b32 favorite source} nextAfter release fetchedAt updating updateFailure } }",
        r#"{ i2pSiteFavorite(host:"x.i2p") }"#,
        r#"{ i2pSiteScriptsChoice(host:"x.i2p") }"#,
        r#"{ i2pSitePage(host:"x.i2p") {at icon transitions} }"#,
        r#"subscription { i2pSiteTransitions(host:"x.i2p") {transitions arrived} }"#,
        "mutation {saveI2pBrowsing(input:{enabled:true}) {login {username password}}}",
        "mutation {newI2pBrowsingPassword {username password}}",
        "mutation {updateI2pAddressBook}",
        r#"mutation {openI2pSite(host:"x.i2p") {host pass scripts}}"#,
        r#"mutation {revisitI2pSitePage(host:"x.i2p",at:"/")}"#,
        r#"mutation {setI2pSiteFavorite(name:"x.i2p",favorite:true)}"#,
        r#"mutation {setI2pSiteScripts(host:"x.i2p",scripts:false)}"#,
        "mutation {clearI2pRouters}",
        "mutation {clearI2pHistory}",
        "mutation {resetI2pIdentity}",
    ] {
        for scope in [CallerScope::Read, CallerScope::Control] {
            let input = if document.contains("I2pNameInput!") {
                json!({"name":"x.i2p","addressBase64":""})
            } else {
                json!({"ipv6":true})
            };
            let request = Request::new(document)
                .data(scope)
                .variables(serde_json::from_value::<Variables>(json!({"input":input})).unwrap());
            let result = schema.execute_stream(request).next().await.unwrap();
            assert_eq!(result.errors.len(), 1, "{document} {:?}", result.errors);
            assert_eq!(
                result.errors[0].extensions().get("code"),
                Some(&Value::from("FORBIDDEN")),
                "{document} {:?}",
                result.errors
            );
        }
    }
}

#[tokio::test]
async fn platform_support_does_not_start_or_read_the_router() {
    let request = Request::new("{i2pRouterStatus {supported}}").data(CallerScope::Admin);
    let result = schema().execute(request).await;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(
        serde_json::to_value(&result.data).unwrap()["i2pRouterStatus"]["supported"],
        cfg!(target_pointer_width = "64")
    );
}
