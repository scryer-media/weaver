// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Surfshark: the four public cluster lists. Translated from gluetun's
// updater (internal/provider/surfshark/updater, MIT, Copyright (c) 2018
// Quentin McGaw), modified 2026-12-05: only the cluster lists are read
// (gluetun's OpenVPN zip carries no WireGuard server), and hostnames are
// kept as the servers' endpoints and resolved when a proxy dials, where
// gluetun resolves them while updating.

use super::{
    CountryCodes, LIST_BODY_LIMIT, ProviderDescriptor, ProviderHttp, ProviderServer,
    ServerFilterKind, SessionBlob, SignInKind, VpnProvider, VpnProviderRefusal, WireGuardDefaults,
    base_server, bounded, decode_json, fetch_list, finish_list, parse_off_runtime,
};
use serde::Deserialize;

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: "surfshark",
    name: "Surfshark",
    sign_in: SignInKind::None,
    filters: &[
        ServerFilterKind::Country,
        ServerFilterKind::Region,
        ServerFilterKind::City,
        ServerFilterKind::Name,
    ],
    wireguard: WireGuardDefaults {
        port: 51820,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

const URL: &str = "https://api.surfshark.com/v4/server/clusters";
const CLUSTERS: [&str; 4] = ["generic", "double", "static", "obfuscated"];

pub struct Surfshark;

#[async_trait::async_trait]
impl VpnProvider for Surfshark {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        let mut pages = Vec::with_capacity(CLUSTERS.len());
        for cluster in CLUSTERS {
            let url = format!("{URL}/{cluster}");
            pages.push(fetch_list(http, "vpn-provider-surfshark", url, LIST_BODY_LIMIT).await?);
        }
        parse_off_runtime(move || parse(&pages)).await
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cluster {
    #[serde(default)]
    connection_name: String,
    #[serde(default)]
    region: String,
    #[serde(default)]
    country: String,
    #[serde(default)]
    location: String,
    #[serde(default)]
    pub_key: String,
}

pub fn parse(pages: &[Vec<u8>]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let codes = CountryCodes::new();
    let mut servers = Vec::new();
    for page in pages {
        let clusters: Vec<Cluster> = decode_json(page)?;
        servers.extend(
            clusters
                .into_iter()
                .filter(|cluster| !cluster.pub_key.is_empty())
                .map(|cluster| {
                    let mut row = base_server(&cluster.connection_name, &cluster.pub_key);
                    row.region = bounded(&cluster.region);
                    row.country = bounded(&cluster.country);
                    row.country_code = codes.code(&row.country);
                    row.city = bounded(&cluster.location);
                    row
                }),
        );
    }
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vpn_providers::test_http::{MockHttp, answer};

    const GENERIC: &str = r#"[
      {"country":"Switzerland","countryCode":"CH","region":"Europe","location":"Zurich",
       "connectionName":"ch-zur.prod.surfshark.com","pubKey":"KEYCH","load":12},
      {"country":"Japan","region":"Asia Pacific","location":"Tokyo","connectionName":"jp-tok.prod.surfshark.com","pubKey":""}
    ]"#;
    const STATIC: &str = r#"[
      {"country":"Switzerland","region":"Europe","location":"Zurich","connectionName":"ch-zur.prod.surfshark.com","pubKey":"KEYCH"},
      {"country":"Germany","region":"Europe","location":"Frankfurt am Main","connectionName":"de-fra-st001.prod.surfshark.com","pubKey":"KEYDE"}
    ]"#;

    #[tokio::test]
    async fn clusters_with_a_key_become_rows_named_by_host() {
        let http = MockHttp::default()
            .on(&format!("{URL}/generic"), |_| answer(200, GENERIC))
            .on(&format!("{URL}/static"), |_| answer(200, STATIC))
            .on(URL, |_| answer(200, "[]"));
        let servers = Surfshark.fetch_servers(&http, None).await.unwrap();
        assert_eq!(http.seen().len(), 4);
        assert_eq!(
            servers
                .iter()
                .map(ProviderServer::endpoint)
                .collect::<Vec<_>>(),
            vec![
                "ch-zur.prod.surfshark.com",
                "de-fra-st001.prod.surfshark.com"
            ]
        );
        let ch = &servers[0];
        assert_eq!(
            (ch.country_code.as_str(), ch.country.as_str()),
            ("CH", "Switzerland")
        );
        assert_eq!((ch.region.as_str(), ch.city.as_str()), ("Europe", "Zurich"));
        assert_eq!(ch.public_key, "KEYCH");
    }
}
