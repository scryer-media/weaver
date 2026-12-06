// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// AirVPN: the public status list. Translated from gluetun's updater
// (internal/provider/airvpn/updater, MIT, Copyright (c) 2018 Quentin
// McGaw), modified 2026-12-05: one row per server carries both entry
// addresses, where gluetun lists an IPv4 and an IPv6 server.

use super::{
    LIST_BODY_LIMIT, ProviderDescriptor, ProviderHttp, ProviderServer, ServerFilterKind,
    SessionBlob, SignInKind, VpnProvider, VpnProviderRefusal, WireGuardDefaults, base_server,
    bounded, decode_json, fetch_list, finish_list, parse_off_runtime,
};
use serde::Deserialize;

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: "airvpn",
    name: "AirVPN",
    sign_in: SignInKind::None,
    filters: &[
        ServerFilterKind::Country,
        ServerFilterKind::Region,
        ServerFilterKind::City,
        ServerFilterKind::Name,
    ],
    wireguard: WireGuardDefaults {
        port: 1637,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

const URL: &str = "https://airvpn.org/api/status/";
// Every AirVPN server answers to the one key gluetun names.
const PUBLIC_KEY: &str = "PyLCXAQT8KkM4T+dUsOQfn+Ub3pGxfGlxkIApuig+hk=";

pub struct AirVpn;

#[async_trait::async_trait]
impl VpnProvider for AirVpn {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        let body = fetch_list(http, "vpn-provider-airvpn", URL, LIST_BODY_LIMIT).await?;
        parse_off_runtime(move || parse(&body)).await
    }
}

#[derive(Deserialize)]
struct Status {
    #[serde(default)]
    servers: Vec<Server>,
}

#[derive(Deserialize)]
struct Server {
    #[serde(default)]
    public_name: String,
    #[serde(default)]
    country_name: String,
    #[serde(default)]
    country_code: String,
    #[serde(default)]
    location: String,
    #[serde(default)]
    continent: String,
    #[serde(default)]
    ip_v4_in1: String,
    #[serde(default)]
    ip_v6_in1: String,
    #[serde(default)]
    health: String,
}

pub fn parse(body: &[u8]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let status: Status = decode_json(body)?;
    let servers = status
        .servers
        .into_iter()
        .filter(|server| server.health == "ok")
        .map(|server| {
            let code = bounded(&server.country_code);
            let mut row = base_server(&format!("{code}.vpn.airdns.org"), PUBLIC_KEY);
            row.entry_ipv4 = server.ip_v4_in1.parse().ok();
            row.entry_ipv6 = server.ip_v6_in1.parse().ok();
            row.name = bounded(&server.public_name);
            row.country_code = code.to_ascii_uppercase();
            row.country = bounded(&server.country_name);
            row.city = bounded(&server.location.replace(", ", " ").replace(',', ""));
            row.region = bounded(&server.continent);
            row
        })
        // The shared hostname is not a server's own: a row needs its address.
        .filter(|row| row.entry_ipv4.is_some())
        .collect();
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vpn_providers::test_http::{MockHttp, answer};

    const STATUS: &str = r#"{"servers":[
      {"public_name":"Alchiba","country_name":"Netherlands","country_code":"nl","location":"Amsterdam, North Holland",
       "continent":"Europe","ip_v4_in1":"213.152.161.1","ip_v4_in3":"213.152.161.3","ip_v6_in1":"2a00:1678:2470:1::1","health":"ok"},
      {"public_name":"Down","country_name":"Netherlands","country_code":"nl","location":"Amsterdam",
       "continent":"Europe","ip_v4_in1":"213.152.161.9","health":"warning"}
    ]}"#;

    #[tokio::test]
    async fn healthy_servers_become_rows() {
        let http = MockHttp::default().on(URL, |_| answer(200, STATUS));
        let servers = AirVpn.fetch_servers(&http, None).await.unwrap();
        assert_eq!(servers.len(), 1);
        let row = &servers[0];
        assert_eq!(row.endpoint(), "213.152.161.1");
        assert_eq!(row.entry_ipv6, Some("2a00:1678:2470:1::1".parse().unwrap()));
        assert_eq!(row.hostname, "nl.vpn.airdns.org");
        assert_eq!(row.name, "Alchiba");
        assert_eq!(
            (row.country_code.as_str(), row.country.as_str()),
            ("NL", "Netherlands")
        );
        assert_eq!(row.city, "Amsterdam North Holland");
        assert_eq!(row.region, "Europe");
        assert_eq!(row.public_key, PUBLIC_KEY);
        assert!(!http.seen()[0].post);
    }
}
