// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The VPN provider account fields, end to end through the schema, with the
// provider's list answered in the process: nothing leaves it.

// Proving the engine types Send and Sync goes deeper than the default limit.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::{
    FailingDbOperation, TestHarness, assert_has_errors, assert_no_errors, response_data,
};
use weaver_server_core::auth::CallerScope;
use weaver_server_core::vpn_accounts::{
    ProviderHttp, ProviderRequest, ProviderResponse, VpnProviderRefusal, async_trait,
};

const KEY: &str = "yAnz5TF+lXXJte14tji3zlMNq+hd2rYUIgJBgB3fBmk=";

const RELAYS: &str = r#"[
  {"hostname":"se-got-wg-001","country_name":"Sweden","city_name":"Gothenburg","active":true,"owned":true,
   "provider":"31173","ipv4_addr_in":"185.213.154.66","type":"wireguard",
   "pubkey":"5JMPeO7gXIbR5CnUa/NPNK4L5GqUnreF0/Bozai4pl4="},
  {"hostname":"se-sto-wg-002","country_name":"Sweden","city_name":"Stockholm","active":true,"owned":false,
   "provider":"m247","ipv4_addr_in":"185.213.154.67","type":"wireguard",
   "pubkey":"xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg="},
  {"hostname":"us-nyc-wg-301","country_name":"USA","city_name":"New York, NY","active":true,"owned":false,
   "provider":"xtom","ipv4_addr_in":"146.70.165.2","type":"wireguard",
   "pubkey":"FpCyhws9cxwWoV4xELtfJvjJN+zQVRPISllRWgeopVE="}
]"#;

// Answers every provider call with the relay list, and counts them.
#[derive(Default)]
struct Relays {
    calls: AtomicUsize,
}

#[async_trait]
impl ProviderHttp for Relays {
    async fn send(
        &self,
        _request: ProviderRequest,
    ) -> Result<ProviderResponse, VpnProviderRefusal> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ProviderResponse {
            status: 200,
            body: RELAYS.as_bytes().to_vec(),
        })
    }
}

fn link_mutation() -> String {
    format!(
        r#"mutation {{ linkVpnProviderAccount(input: {{
            provider: MULLVAD, label: "Home",
            tunnel: {{ privateKey: "{KEY}", tunnelAddresses: ["10.64.1.2/32"] }}
        }}) {{ status account {{ id }} }} }}"#
    )
}

async fn linked() -> (TestHarness, Arc<Relays>, u64) {
    let relays = Arc::new(Relays::default());
    let h = TestHarness::new_with_vpn_http(relays.clone()).await;
    let result = h.execute(&link_mutation()).await;
    assert_no_errors(&result);
    let data = response_data(&result);
    assert_eq!(data["linkVpnProviderAccount"]["status"], "DONE");
    let id = data["linkVpnProviderAccount"]["account"]["id"]
        .as_u64()
        .unwrap();
    (h, relays, id)
}

#[tokio::test]
async fn every_field_is_admin_only() {
    let relays = Arc::new(Relays::default());
    let h = TestHarness::new_with_vpn_http(relays.clone()).await;
    for scope in [CallerScope::Read, CallerScope::Control] {
        assert_has_errors(&h.execute_as("{ vpnProviders { id } }", scope).await);
        assert_has_errors(&h.execute_as("{ vpnProviderAccounts { id } }", scope).await);
        assert_has_errors(&h.execute_as(&link_mutation(), scope).await);
    }
    assert_eq!(
        relays.calls.load(Ordering::SeqCst),
        0,
        "a refused link calls no provider"
    );
}

#[tokio::test]
async fn the_providers_are_listed_with_their_filters() {
    let h = TestHarness::new_with_vpn_http(Arc::new(Relays::default())).await;
    let result = h
        .execute("{ vpnProviders { id signIn tunnelSource filters } }")
        .await;
    assert_no_errors(&result);
    let providers = response_data(&result)["vpnProviders"].clone();
    let ids: Vec<&str> = providers
        .as_array()
        .unwrap()
        .iter()
        .map(|provider| provider["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        [
            "AIRVPN",
            "FASTESTVPN",
            "IVPN",
            "MULLVAD",
            "NORDVPN",
            "PIA",
            "PROTONVPN",
            "SURFSHARK",
            "WINDSCRIBE"
        ]
    );
    for (id, sign_in, tunnel_source) in [
        ("MULLVAD", "NONE", "CONFIGURATION"),
        ("PIA", "USERNAME_PASSWORD", "REGISTERED"),
        ("PROTONVPN", "EMAIL_PASSWORD", "CONFIGURATION"),
    ] {
        let provider = providers
            .as_array()
            .unwrap()
            .iter()
            .find(|provider| provider["id"] == id)
            .unwrap();
        assert_eq!(provider["signIn"], sign_in, "{id}");
        assert_eq!(provider["tunnelSource"], tunnel_source, "{id}");
    }
}

#[tokio::test]
async fn a_linked_accounts_servers_page_and_filter_in_the_database() {
    let (h, relays, id) = linked().await;
    assert_eq!(
        relays.calls.load(Ordering::SeqCst),
        1,
        "linking reads the list once"
    );

    let page = |filter: &str, limit: u32, offset: u32| {
        format!(
            r#"{{ vpnProviderServers(accountId: {id}, filter: {filter}, limit: {limit}, offset: {offset}) {{
                total limit offset items {{ endpoint name country city owned port }} }} }}"#
        )
    };
    let result = h.execute(&page("{}", 2, 0)).await;
    assert_no_errors(&result);
    let data = response_data(&result)["vpnProviderServers"].clone();
    assert_eq!(data["total"], 3);
    assert_eq!(data["items"].as_array().unwrap().len(), 2);
    let result = h.execute(&page("{}", 2, 2)).await;
    assert_no_errors(&result);
    let data = response_data(&result)["vpnProviderServers"].clone();
    assert_eq!(data["items"].as_array().unwrap().len(), 1);

    let result = h
        .execute(&page(r#"{ country: "Sweden", owned: true }"#, 50, 0))
        .await;
    assert_no_errors(&result);
    let data = response_data(&result)["vpnProviderServers"].clone();
    assert_eq!(data["total"], 1);
    assert_eq!(data["items"][0]["endpoint"], "185.213.154.66");
    assert_eq!(data["items"][0]["port"], 51820);

    // A limit past the maximum is clamped, never refused.
    let result = h.execute(&page("{}", 100_000, 0)).await;
    assert_no_errors(&result);
    assert_eq!(response_data(&result)["vpnProviderServers"]["limit"], 200);

    // Mullvad has no category: a filter the provider lacks is refused.
    let refused = h.execute(&page(r#"{ category: "P2P" }"#, 50, 0)).await;
    assert_has_errors(&refused);

    let result = h
        .execute(&format!(
            r#"{{ vpnServerCountries(accountId: {id}) {{ name servers }}
                 cities: vpnServerAttributeValues(accountId: {id}, attribute: CITY, country: "Sweden") {{ value servers }} }}"#
        ))
        .await;
    assert_no_errors(&result);
    let data = response_data(&result);
    assert_eq!(
        data["vpnServerCountries"],
        serde_json::json!([{"name": "Sweden", "servers": 2}, {"name": "USA", "servers": 1}])
    );
    assert_eq!(
        data["cities"],
        serde_json::json!([{"value": "Gothenburg", "servers": 1}, {"value": "Stockholm", "servers": 1}])
    );
}

// A query that does not select `items` reads no page of servers: with the
// page read made to fail, the count and the paging values still answer.
#[tokio::test]
async fn the_server_page_is_read_only_when_items_is_selected() {
    let (h, _relays, id) = linked().await;
    let _failing = FailingDbOperation::new("vpn.servers.list");
    let result = h
        .execute(&format!(
            r#"{{ vpnProviderServers(accountId: {id}) {{ total limit offset }} }}"#
        ))
        .await;
    assert_no_errors(&result);
    let data = response_data(&result)["vpnProviderServers"].clone();
    assert_eq!(data["total"], 3);
    assert_eq!(data["offset"], 0);

    let read = h
        .execute(&format!(
            r#"{{ vpnProviderServers(accountId: {id}) {{ items {{ endpoint }} }} }}"#
        ))
        .await;
    assert_has_errors(&read);
}

#[tokio::test]
async fn servers_become_wireguard_proxies_linked_to_their_server() {
    let (h, _relays, id) = linked().await;
    let result = h
        .execute(&format!(
            r#"mutation {{ createProxiesFromVpnServers(accountId: {id}, endpoints: ["185.213.154.66"]) {{
                id kind enabled host port }} }}"#
        ))
        .await;
    assert_no_errors(&result);
    let created = response_data(&result)["createProxiesFromVpnServers"][0].clone();
    assert_eq!(created["kind"], "WIRE_GUARD");
    assert_eq!(created["enabled"], true);
    assert_eq!(created["host"], "185.213.154.66");
    assert_eq!(created["port"], 51820);
    let proxy = created["id"].as_u64().unwrap();

    let result = h
        .execute(&format!(
            r#"{{ vpnProxyLinks(accountId: {id}) {{ proxyId accountId endpoint serverName listed }} }}"#
        ))
        .await;
    assert_no_errors(&result);
    assert_eq!(
        response_data(&result)["vpnProxyLinks"],
        serde_json::json!([{
            "proxyId": proxy, "accountId": id, "endpoint": "185.213.154.66",
            "serverName": "se-got-wg-001", "listed": true
        }])
    );

    // A server not in the list makes nothing.
    let refused = h
        .execute(&format!(
            r#"mutation {{ createProxiesFromVpnServers(accountId: {id}, endpoints: ["198.51.100.1"]) {{ id }} }}"#
        ))
        .await;
    assert_has_errors(&refused);
}

#[tokio::test]
async fn an_unlinked_account_is_gone_with_its_servers() {
    let (h, _relays, id) = linked().await;
    let result = h
        .execute(&format!(
            r#"mutation {{ unlinkVpnProviderAccount(accountId: {id}) }}"#
        ))
        .await;
    assert_no_errors(&result);
    let result = h.execute("{ vpnProviderAccounts { id } }").await;
    assert_no_errors(&result);
    assert_eq!(
        response_data(&result)["vpnProviderAccounts"],
        serde_json::json!([])
    );
    let gone = h
        .execute(&format!(
            r#"{{ vpnProviderServers(accountId: {id}) {{ total }} }}"#
        ))
        .await;
    assert_has_errors(&gone);
}

// A region list PIA signed. Nothing dials the addresses in it.
const PIA_LIST: &str =
    include_str!("../../../weaver-server-net-runtime/tests/fixtures/pia_servers_v6.txt");

// PIA's sign-in, region list and servers, answered in the process. Every
// registration gives the tunnel another address.
#[derive(Default)]
struct Pia {
    registered: AtomicUsize,
}

#[async_trait]
impl ProviderHttp for Pia {
    async fn send(&self, request: ProviderRequest) -> Result<ProviderResponse, VpnProviderRefusal> {
        let body = if request.url.ends_with("/v5/api_token") {
            r#"{"api_token":"a","expires_at":"2999-01-01T00:00:00Z"}"#.to_owned()
        } else if request.url.ends_with("/v5/vpn_token") {
            r#"{"vpn_secret1":"b","vpn_secret2":"c","expires_at":"2999-01-01T00:00:00Z"}"#
                .to_owned()
        } else if request.url.contains("/vpninfo/servers/") {
            PIA_LIST.to_owned()
        } else {
            assert!(
                request
                    .url
                    .starts_with("https://158.173.241.133:1337/addKey?")
            );
            let n = self.registered.fetch_add(1, Ordering::SeqCst) + 1;
            format!(
                r#"{{"status":"OK","server_key":"xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=",
                    "server_port":1337,"peer_ip":"10.1.0.{n}","dns_servers":["10.0.0.243"]}}"#
            )
        };
        Ok(ProviderResponse {
            status: 200,
            body: body.into_bytes(),
        })
    }
}

// PIA from the sign-in to a renewed proxy: no configuration is given, the
// chosen region becomes a proxy, and a refresh gives it a new key. Nothing
// typed to sign in, and no key, is in an answer.
#[tokio::test]
async fn a_pia_account_makes_proxies_and_renews_their_keys() {
    let h = TestHarness::new_with_vpn_http(Arc::new(Pia::default())).await;
    let link = |tunnel: &str| {
        format!(
            r#"mutation {{ linkVpnProviderAccount(input: {{
                provider: PIA, {tunnel} signIn: {{ username: "p0000000", password: "typed" }}
            }}) {{ status account {{ id label }} }} }}"#
        )
    };
    let refused = h
        .execute(&link(&format!(r#"tunnel: {{ privateKey: "{KEY}" }},"#)))
        .await;
    assert_has_errors(&refused);
    let result = h.execute(&link("")).await;
    assert_no_errors(&result);
    let account = response_data(&result)["linkVpnProviderAccount"]["account"].clone();
    assert_eq!(account["label"], "PIA (Private Internet Access)");
    let id = account["id"].as_u64().unwrap();

    let result = h
        .execute(&format!(
            r#"{{ vpnProviderServers(accountId: {id}, filter: {{ name: "SE Stockholm" }}) {{ items {{ endpoint name country port }} }} }}"#
        ))
        .await;
    assert_no_errors(&result);
    assert_eq!(
        response_data(&result)["vpnProviderServers"]["items"],
        serde_json::json!([{ "endpoint": "sweden", "name": "SE Stockholm", "country": "Sweden", "port": 1337 }])
    );

    let result = h
        .execute(&format!(
            r#"mutation {{ createProxiesFromVpnServers(accountId: {id}, endpoints: ["sweden"]) {{
                id name kind host port tunnelAddresses }} }}"#
        ))
        .await;
    assert_no_errors(&result);
    let proxy = response_data(&result)["createProxiesFromVpnServers"][0].clone();
    assert_eq!(proxy["name"], "SE Stockholm");
    assert_eq!(proxy["kind"], "WIRE_GUARD");
    assert_eq!(proxy["host"], "158.173.241.133");
    assert_eq!(proxy["tunnelAddresses"], serde_json::json!(["10.1.0.1/32"]));

    let result = h
        .execute(&format!(
            r#"mutation {{ refreshVpnProviderAccount(accountId: {id}) {{ updatedProxyIds }} }}"#
        ))
        .await;
    assert_no_errors(&result);
    assert_eq!(
        response_data(&result)["refreshVpnProviderAccount"]["updatedProxyIds"],
        serde_json::json!([proxy["id"]])
    );
    let result = h.execute("{ proxyProfiles { tunnelAddresses } }").await;
    assert_no_errors(&result);
    assert_eq!(
        response_data(&result)["proxyProfiles"],
        serde_json::json!([{ "tunnelAddresses": ["10.1.0.2/32"] }])
    );
}
