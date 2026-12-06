// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// FastestVPN: the server table its support site serves, one page per
// protocol. Translated from gluetun's updater
// (internal/provider/fastestvpn/updater, MIT, Copyright (c) 2018 Quentin
// McGaw), modified 2026-12-05: hostnames are kept as the servers'
// endpoints and resolved when a proxy dials, where gluetun resolves them
// while updating.

use super::{
    CountryCodes, PROVIDER_REQUEST_TIMEOUT, ProviderDescriptor, ProviderHttp, ProviderMethod,
    ProviderRequest, ProviderServer, ServerFilterKind, SessionBlob, SignInKind, VpnProvider,
    VpnProviderRefusal, WireGuardDefaults, base_server, bounded, expect_ok, finish_list,
    parse_off_runtime,
};

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: "fastestvpn",
    name: "FastestVPN",
    sign_in: SignInKind::None,
    filters: &[
        ServerFilterKind::Country,
        ServerFilterKind::City,
        ServerFilterKind::Name,
    ],
    wireguard: WireGuardDefaults {
        port: 51820,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

const URL: &str = "https://support.fastestvpn.com/wp-admin/admin-ajax.php";
// Every host in each table serves WireGuard, all with this key.
const PROTOCOLS: [&str; 3] = ["ikev2", "tcp", "udp"];
const PUBLIC_KEY: &str = "658QxufMbjOTmB61Z7f+c7Rjg7oqWLnepTalqBERjF0=";
const PAGE_BODY_LIMIT: u64 = 8 * 1024 * 1024;

pub struct FastestVpn;

#[async_trait::async_trait]
impl VpnProvider for FastestVpn {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        let mut pages = Vec::with_capacity(PROTOCOLS.len());
        for protocol in PROTOCOLS {
            let request = ProviderRequest {
                label: "vpn-provider-fastestvpn",
                url: URL.to_owned(),
                method: ProviderMethod::PostForm(vec![
                    ("action", "vpn_servers".to_owned()),
                    ("protocol", protocol.to_owned()),
                ]),
                headers: Vec::new(),
                limit: PAGE_BODY_LIMIT,
                timeout: PROVIDER_REQUEST_TIMEOUT,
            };
            pages.push(expect_ok(http.send(request).await?)?);
        }
        parse_off_runtime(move || parse(&pages)).await
    }
}

// One table row: country, city, hostname.
fn rows(mut page: &[u8]) -> Result<Vec<[String; 3]>, VpnProviderRefusal> {
    let mut rows = Vec::new();
    while let Some((row, after)) = next_block(page, b"<tr>", b"</tr>") {
        page = &page[after..];
        let mut row = row;
        let mut cells: [String; 3] = Default::default();
        for cell in &mut cells {
            let (block, after) =
                next_block(row, b"<td>", b"</td>").ok_or(VpnProviderRefusal::BadResponse)?;
            row = &row[after..];
            let inner = &block[b"<td>".len()..block.len() - b"</td>".len()];
            *cell = String::from_utf8_lossy(inner).into_owned();
        }
        rows.push(cells);
    }
    Ok(rows)
}

// The first `start`..`end` block of `data`, tokens included, and the
// offset just past it.
fn next_block<'a>(data: &'a [u8], start: &[u8], end: &[u8]) -> Option<(&'a [u8], usize)> {
    let from = find(data, start)?;
    let to = from + start.len() + find(&data[from + start.len()..], end)? + end.len();
    Some((&data[from..to], to))
}

fn find(data: &[u8], token: &[u8]) -> Option<usize> {
    data.windows(token.len()).position(|window| window == token)
}

pub fn parse(pages: &[Vec<u8>]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let codes = CountryCodes::new();
    let mut order: Vec<String> = Vec::new();
    let mut by_host: std::collections::HashMap<String, ProviderServer> =
        std::collections::HashMap::new();
    for page in pages {
        for [country, city, hostname] in rows(page)? {
            let hostname = bounded(&hostname);
            if hostname.is_empty() {
                continue;
            }
            match by_host.get_mut(&hostname) {
                // A later table's city fills in, as gluetun's does.
                Some(row) => {
                    if !city.trim().is_empty() {
                        row.city = bounded(&city);
                    }
                }
                None => {
                    let mut row = base_server(&hostname, PUBLIC_KEY);
                    row.country = bounded(&country);
                    row.country_code = codes.code(&row.country);
                    row.city = bounded(&city);
                    order.push(hostname.clone());
                    by_host.insert(hostname, row);
                }
            }
        }
    }
    let servers = order
        .into_iter()
        .filter_map(|host| by_host.remove(&host))
        .collect();
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vpn_providers::test_http::{MockHttp, answer};

    const IKEV2: &str = "irrelevant<table>\
        <tr><td>Netherlands</td><td></td><td>nl-wg.jumptoserver.com</td></tr>\
        <tr><td>Germany</td><td>Frankfurt</td><td>de-wg.jumptoserver.com</td></tr></table>";
    const UDP: &str =
        "<tr><td>Netherlands</td><td>Amsterdam</td><td>nl-wg.jumptoserver.com</td></tr>";

    #[tokio::test]
    async fn every_table_host_becomes_one_row() {
        let http = MockHttp::default().on(URL, |seen| {
            let body = String::from_utf8_lossy(&seen.body).into_owned();
            assert!(seen.post);
            assert!(body.starts_with("action=vpn_servers&protocol="), "{body}");
            match body.rsplit('=').next() {
                Some("ikev2") => answer(200, IKEV2),
                Some("udp") => answer(200, UDP),
                _ => answer(200, ""),
            }
        });
        let servers = FastestVpn.fetch_servers(&http, None).await.unwrap();
        assert_eq!(http.seen().len(), 3);
        assert_eq!(
            servers
                .iter()
                .map(ProviderServer::endpoint)
                .collect::<Vec<_>>(),
            vec!["nl-wg.jumptoserver.com", "de-wg.jumptoserver.com"]
        );
        let nl = &servers[0];
        assert_eq!(
            (nl.country_code.as_str(), nl.country.as_str()),
            ("NL", "Netherlands")
        );
        assert_eq!(nl.city, "Amsterdam");
        assert_eq!(nl.public_key, PUBLIC_KEY);
        assert_eq!(servers[1].city, "Frankfurt");
    }

    #[test]
    fn a_row_short_of_cells_is_refused() {
        let page = b"<tr><td>Netherlands</td><td>x</td></tr>".to_vec();
        assert_eq!(parse(&[page]), Err(VpnProviderRefusal::BadResponse));
    }
}
