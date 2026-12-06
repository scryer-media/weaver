// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Windscribe: the public mobile server list. Translated from gluetun's
// updater (internal/provider/windscribe/updater, MIT, Copyright (c) 2018
// Quentin McGaw), modified 2026-12-05: a node in a group with no key is
// skipped, where gluetun refuses the whole list.

use super::{
    LIST_BODY_LIMIT, ProviderDescriptor, ProviderHttp, ProviderServer, ServerFilterKind,
    SessionBlob, SignInKind, VpnProvider, VpnProviderRefusal, WireGuardDefaults, base_server,
    bounded, decode_json, fetch_list, finish_list, parse_off_runtime,
};
use serde::Deserialize;
use std::net::Ipv4Addr;

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: "windscribe",
    name: "Windscribe",
    sign_in: SignInKind::None,
    filters: &[
        ServerFilterKind::Region,
        ServerFilterKind::City,
        ServerFilterKind::Name,
    ],
    wireguard: WireGuardDefaults {
        port: 1194,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

const URL: &str = "https://assets.windscribe.com/serverlist/mob-v2/1/";

pub struct Windscribe;

#[async_trait::async_trait]
impl VpnProvider for Windscribe {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        // The list is cached by path; the time breaks the cache, as
        // gluetun's request does.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or_default();
        let url = format!("{URL}{now}");
        let body = fetch_list(http, "vpn-provider-windscribe", url, LIST_BODY_LIMIT).await?;
        parse_off_runtime(move || parse(&body)).await
    }
}

#[derive(Deserialize)]
struct List {
    #[serde(default)]
    data: Vec<Region>,
}

#[derive(Deserialize)]
struct Region {
    #[serde(default)]
    name: String,
    #[serde(default)]
    groups: Vec<Group>,
}

#[derive(Deserialize)]
struct Group {
    #[serde(default)]
    city: String,
    #[serde(default)]
    nodes: Vec<Node>,
    #[serde(default)]
    wg_pubkey: String,
}

#[derive(Deserialize)]
struct Node {
    #[serde(default)]
    hostname: String,
    // The WireGuard entry; a node without one serves no WireGuard.
    #[serde(default)]
    ip3: String,
}

pub fn parse(body: &[u8]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let list: List = decode_json(body)?;
    let mut servers = Vec::new();
    for region in list.data {
        for group in region.groups {
            for node in group.nodes {
                let Ok(ip) = node.ip3.parse::<Ipv4Addr>() else {
                    continue;
                };
                let mut row = base_server(&node.hostname, &group.wg_pubkey);
                row.entry_ipv4 = Some(ip);
                row.region = bounded(&region.name);
                row.city = bounded(&group.city);
                servers.push(row);
            }
        }
    }
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vpn_providers::test_http::{MockHttp, answer};

    const LIST: &str = r#"{"data":[
      {"name":"US East","groups":[
        {"city":"New York","ovpn_x509":"us-east.windscribe.com","wg_pubkey":"KEYNY","nodes":[
          {"hostname":"us-east-001.whiskergalaxy.com","ip":"104.0.0.1","ip2":"104.0.0.2","ip3":"104.0.0.3"},
          {"hostname":"us-east-002.whiskergalaxy.com","ip":"104.0.0.4","ip2":"104.0.0.5"}
        ]}
      ]},
      {"name":"Canada East","groups":[
        {"city":"Montreal","wg_pubkey":"","nodes":[{"hostname":"ca-001.whiskergalaxy.com","ip3":"144.0.0.3"}]}
      ]}
    ]}"#;

    #[tokio::test]
    async fn nodes_with_a_wireguard_entry_become_rows() {
        let http = MockHttp::default().on(URL, |_| answer(200, LIST));
        let servers = Windscribe.fetch_servers(&http, None).await.unwrap();
        assert_eq!(servers.len(), 1);
        let row = &servers[0];
        assert_eq!(row.endpoint(), "104.0.0.3");
        assert_eq!(row.hostname, "us-east-001.whiskergalaxy.com");
        assert_eq!(
            (row.region.as_str(), row.city.as_str()),
            ("US East", "New York")
        );
        assert!(row.country.is_empty());
        assert_eq!(row.public_key, "KEYNY");
        // The cache breaker follows the list's path.
        let url = &http.seen()[0].url;
        assert!(
            url[URL.len()..].bytes().all(|b| b.is_ascii_digit()),
            "{url}"
        );
    }
}
