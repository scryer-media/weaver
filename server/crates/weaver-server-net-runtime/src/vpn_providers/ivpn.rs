// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// IVPN: the public server statistics. Translated from gluetun's updater
// (internal/provider/ivpn/updater, MIT, Copyright (c) 2018 Quentin McGaw),
// modified 2026-12-05: hostnames are kept as the servers' endpoints and
// resolved when a proxy dials, where gluetun resolves them while updating.

use super::{
    CountryCodes, LIST_BODY_LIMIT, ProviderDescriptor, ProviderHttp, ProviderServer,
    ServerFilterKind, SessionBlob, SignInKind, VpnProvider, VpnProviderRefusal, WireGuardDefaults,
    base_server, bounded, decode_json, fetch_list, finish_list, parse_off_runtime,
};
use serde::Deserialize;

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: "ivpn",
    name: "IVPN",
    sign_in: SignInKind::None,
    filters: &[
        ServerFilterKind::Country,
        ServerFilterKind::Region,
        ServerFilterKind::City,
        ServerFilterKind::Name,
        ServerFilterKind::Isp,
    ],
    wireguard: WireGuardDefaults {
        port: 58237,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

const URL: &str = "https://api.ivpn.net/v4/servers/stats";

pub struct Ivpn;

#[async_trait::async_trait]
impl VpnProvider for Ivpn {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        let body = fetch_list(http, "vpn-provider-ivpn", URL, LIST_BODY_LIMIT).await?;
        parse_off_runtime(move || parse(&body)).await
    }
}

#[derive(Deserialize)]
struct Stats {
    #[serde(default)]
    servers: Vec<Server>,
}

#[derive(Deserialize)]
struct Server {
    #[serde(default)]
    hostnames: Hostnames,
    #[serde(default)]
    country: String,
    #[serde(default)]
    city: String,
    #[serde(default)]
    isp: String,
    #[serde(default)]
    wg_public_key: String,
}

#[derive(Deserialize, Default)]
struct Hostnames {
    #[serde(default)]
    wireguard: String,
}

pub fn parse(body: &[u8]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let stats: Stats = decode_json(body)?;
    let codes = CountryCodes::new();
    let servers = stats
        .servers
        .into_iter()
        .filter(|server| !server.hostnames.wireguard.is_empty())
        .map(|server| {
            let mut row = base_server(&server.hostnames.wireguard, &server.wg_public_key);
            // "City, Region", as gluetun splits it.
            let (city, region) = server
                .city
                .split_once(", ")
                .unwrap_or((server.city.as_str(), ""));
            row.city = bounded(city);
            row.region = bounded(region);
            row.country = bounded(&server.country);
            row.country_code = codes.code(&row.country);
            row.isp = bounded(&server.isp);
            row
        })
        .collect();
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vpn_providers::test_http::{MockHttp, answer};

    const STATS: &str = r#"{"servers":[
      {"gateway":"nl.gw.ivpn.net","hostnames":{"openvpn":"nl4.gw.ivpn.net","wireguard":"nl4.wg.ivpn.net"},
       "is_active":true,"country":"Netherlands","city":"Amsterdam","isp":"Datapacket","wg_public_key":"KEYNL"},
      {"hostnames":{"openvpn":"us-ca1.gw.ivpn.net","wireguard":""},"country":"United States","city":"Los Angeles, CA",
       "isp":"Quadranet","wg_public_key":""},
      {"hostnames":{"openvpn":"","wireguard":"us-ca2.wg.ivpn.net"},"country":"United States","city":"Los Angeles, CA",
       "isp":"Quadranet","wg_public_key":"KEYUS"}
    ]}"#;

    #[tokio::test]
    async fn wireguard_hosts_become_rows_named_by_host() {
        let http = MockHttp::default().on(URL, |_| answer(200, STATS));
        let servers = Ivpn.fetch_servers(&http, None).await.unwrap();
        assert_eq!(
            servers
                .iter()
                .map(ProviderServer::endpoint)
                .collect::<Vec<_>>(),
            vec!["nl4.wg.ivpn.net", "us-ca2.wg.ivpn.net"]
        );
        let nl = &servers[0];
        assert_eq!(nl.entry_ipv4, None);
        assert_eq!(
            (nl.country_code.as_str(), nl.country.as_str()),
            ("NL", "Netherlands")
        );
        assert_eq!((nl.city.as_str(), nl.region.as_str()), ("Amsterdam", ""));
        assert_eq!(nl.isp, "Datapacket");
        assert_eq!(nl.public_key, "KEYNL");
        let us = &servers[1];
        assert_eq!(
            (us.city.as_str(), us.region.as_str()),
            ("Los Angeles", "CA")
        );
        assert_eq!(us.country_code, "US");
    }
}
