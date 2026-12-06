// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Mullvad: the public relay list. Translated from gluetun's updater
// (internal/provider/mullvad/updater, MIT, Copyright (c) 2018 Quentin
// McGaw), modified 2026-12-05: a relay of a type other than WireGuard is
// skipped, where gluetun refuses the whole list.

use super::{
    CountryCodes, LIST_BODY_LIMIT, ProviderDescriptor, ProviderHttp, ProviderServer,
    ServerFilterKind, SessionBlob, SignInKind, VpnProvider, VpnProviderRefusal, WireGuardDefaults,
    base_server, bounded, decode_json, fetch_list, finish_list, parse_off_runtime,
};
use serde::Deserialize;

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: "mullvad",
    name: "Mullvad",
    sign_in: SignInKind::None,
    filters: &[
        ServerFilterKind::Country,
        ServerFilterKind::City,
        ServerFilterKind::Name,
        ServerFilterKind::Isp,
        ServerFilterKind::Owned,
    ],
    wireguard: WireGuardDefaults {
        port: 51820,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

const URL: &str = "https://api.mullvad.net/www/relays/all/";

pub struct Mullvad;

#[async_trait::async_trait]
impl VpnProvider for Mullvad {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        let body = fetch_list(http, "vpn-provider-mullvad", URL, LIST_BODY_LIMIT).await?;
        parse_off_runtime(move || parse(&body)).await
    }
}

#[derive(Deserialize)]
struct Relay {
    #[serde(default)]
    hostname: String,
    #[serde(default)]
    country_name: String,
    #[serde(default)]
    city_name: String,
    #[serde(default)]
    active: bool,
    #[serde(default)]
    owned: bool,
    #[serde(default)]
    provider: String,
    #[serde(default)]
    ipv4_addr_in: String,
    #[serde(default)]
    ipv6_addr_in: String,
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    pubkey: String,
}

pub fn parse(body: &[u8]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let relays: Vec<Relay> = decode_json(body)?;
    let codes = CountryCodes::new();
    let servers = relays
        .into_iter()
        .filter(|relay| relay.active && relay.kind == "wireguard")
        .map(|relay| {
            let mut row = base_server(&relay.hostname, &relay.pubkey);
            row.entry_ipv4 = relay.ipv4_addr_in.parse().ok();
            row.entry_ipv6 = relay.ipv6_addr_in.parse().ok();
            row.country = bounded(&relay.country_name);
            row.country_code = codes.code(&row.country);
            row.city = bounded(&relay.city_name.replace(',', ""));
            row.isp = bounded(&relay.provider);
            row.owned = relay.owned;
            row
        })
        .collect();
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vpn_providers::test_http::{MockHttp, answer};

    const RELAYS: &str = r#"[
      {"hostname":"se-got-wg-001","country_name":"Sweden","city_name":"Gothenburg","active":true,"owned":true,
       "provider":"31173","ipv4_addr_in":"185.213.154.66","ipv6_addr_in":"2a03:1b20:5:f011::a01f","type":"wireguard",
       "pubkey":"5JMPeO7gXIbR5CnUa/NPNK4L5GqUnreF0/Bozai4pl4="},
      {"hostname":"se-got-br-001","country_name":"Sweden","city_name":"Gothenburg","active":true,"owned":true,
       "provider":"31173","ipv4_addr_in":"185.213.154.117","type":"bridge","pubkey":""},
      {"hostname":"se-got-wg-002","country_name":"Sweden","city_name":"Gothenburg","active":false,"owned":false,
       "provider":"31173","ipv4_addr_in":"185.213.154.67","type":"wireguard","pubkey":"KEY"},
      {"hostname":"us-nyc-wg-301","country_name":"USA","city_name":"New York, NY","active":true,"owned":false,
       "provider":"xtom","ipv4_addr_in":"146.70.165.2","type":"wireguard","pubkey":"KEY2"},
      {"hostname":"se-got-ovpn-001","country_name":"Sweden","city_name":"Gothenburg","active":true,
       "ipv4_addr_in":"185.213.154.70","type":"openvpn"}
    ]"#;

    #[tokio::test]
    async fn active_wireguard_relays_become_rows() {
        let http = MockHttp::default().on(URL, |_| answer(200, RELAYS));
        let servers = Mullvad.fetch_servers(&http, None).await.unwrap();
        assert_eq!(
            servers
                .iter()
                .map(|row| row.hostname.as_str())
                .collect::<Vec<_>>(),
            vec!["se-got-wg-001", "us-nyc-wg-301"]
        );
        let se = &servers[0];
        assert_eq!(se.endpoint(), "185.213.154.66");
        assert_eq!(
            se.entry_ipv6,
            Some("2a03:1b20:5:f011::a01f".parse().unwrap())
        );
        assert_eq!(
            (se.country_code.as_str(), se.country.as_str()),
            ("SE", "Sweden")
        );
        assert_eq!(se.isp, "31173");
        assert!(se.owned);
        assert_eq!(
            se.public_key,
            "5JMPeO7gXIbR5CnUa/NPNK4L5GqUnreF0/Bozai4pl4="
        );
        let us = &servers[1];
        assert_eq!(us.city, "New York NY");
        assert!(!us.owned);
    }
}
