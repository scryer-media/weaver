// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// NordVPN: the public server list. WireGuard servers only, the first IPv4
// and IPv6 entry addresses kept, and the server's name kept as listed.

use super::{
    BuiltinProvider, CountryCodes, ProviderDescriptor, ProviderHttp, ProviderServer,
    ServerFilterKind, SessionBlob, SignInKind, TunnelSource, VpnProvider, VpnProviderRefusal,
    WireGuardDefaults, base_server, bounded, decode_json, fetch_list, finish_list,
    is_wireguard_key, parse_off_runtime,
};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: BuiltinProvider::NordVpn,
    name: "NordVPN",
    sign_in: SignInKind::None,
    tunnel: TunnelSource::Configuration,
    filters: &[
        ServerFilterKind::Country,
        ServerFilterKind::Region,
        ServerFilterKind::City,
        ServerFilterKind::Name,
        ServerFilterKind::Category,
        ServerFilterKind::Dedicated,
    ],
    // The address every NordVPN WireGuard configuration uses.
    wireguard: WireGuardDefaults {
        port: 51820,
        tunnel_addresses: &["10.5.0.2/32"],
        dns_servers: &[],
    },
};

// Every server in one answer.
const URL: &str = "https://api.nordvpn.com/v2/servers?limit=0";
const BODY_LIMIT: u64 = 160 * 1024 * 1024;

pub struct NordVpn;

#[async_trait::async_trait]
impl VpnProvider for NordVpn {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        let body = fetch_list(http, "vpn-provider-nordvpn", URL, BODY_LIMIT).await?;
        parse_off_runtime(move || parse(&body)).await
    }
}

#[derive(Deserialize)]
struct List {
    #[serde(default)]
    servers: Vec<Server>,
    #[serde(default)]
    groups: Vec<Group>,
    #[serde(default)]
    services: Vec<Service>,
    #[serde(default)]
    locations: Vec<Location>,
    #[serde(default)]
    technologies: Vec<Technology>,
}

super::provider_words! { ServerStatus { Online => "online", } }
super::provider_words! { IpKind { Entry => "entry", } }
super::provider_words! { GroupKind { Region => "regions", } }
super::provider_words! { ServiceKind { Vpn => "vpn", } }
super::provider_words! { TechnologyKind { WireGuardUdp => "wireguard_udp", } }
super::provider_words! { MetadataName { PublicKey => "public_key", } }

#[derive(Deserialize)]
struct Server {
    #[serde(default)]
    name: String,
    #[serde(default)]
    hostname: String,
    #[serde(default)]
    status: ServerStatus,
    #[serde(default)]
    location_ids: Vec<u32>,
    #[serde(default)]
    technologies: Vec<ServerTechnology>,
    #[serde(default)]
    group_ids: Vec<u32>,
    #[serde(default)]
    service_ids: Vec<u32>,
    #[serde(default)]
    ips: Vec<ServerIp>,
}

#[derive(Deserialize)]
struct ServerTechnology {
    id: u32,
    #[serde(default)]
    status: ServerStatus,
    #[serde(default)]
    metadata: Vec<Metadata>,
}

#[derive(Deserialize)]
struct Metadata {
    #[serde(default)]
    name: MetadataName,
    #[serde(default)]
    value: String,
}

#[derive(Deserialize)]
struct ServerIp {
    #[serde(default, rename = "type")]
    kind: IpKind,
    ip: IpHolder,
}

#[derive(Deserialize)]
struct IpHolder {
    ip: String,
}

#[derive(Deserialize)]
struct Group {
    id: u32,
    #[serde(default)]
    identifier: String,
    #[serde(default)]
    title: String,
    #[serde(default, rename = "type")]
    kind: GroupType,
}

#[derive(Deserialize, Default)]
struct GroupType {
    #[serde(default)]
    identifier: GroupKind,
}

#[derive(Deserialize)]
struct Service {
    id: u32,
    #[serde(default)]
    identifier: ServiceKind,
}

#[derive(Deserialize)]
struct Location {
    id: u32,
    #[serde(default)]
    country: LocationCountry,
}

#[derive(Deserialize, Default)]
struct LocationCountry {
    #[serde(default)]
    name: String,
    #[serde(default)]
    city: LocationCity,
}

#[derive(Deserialize, Default)]
struct LocationCity {
    #[serde(default)]
    name: String,
}

#[derive(Deserialize)]
struct Technology {
    id: u32,
    #[serde(default)]
    identifier: TechnologyKind,
}

impl Server {
    fn groups<'a>(&'a self, groups: &'a HashMap<u32, Group>) -> impl Iterator<Item = &'a Group> {
        self.group_ids.iter().filter_map(|id| groups.get(id))
    }
    fn region<'a>(&'a self, groups: &'a HashMap<u32, Group>) -> Option<&'a str> {
        self.groups(groups)
            .find(|group| group.kind.identifier == GroupKind::Region)
            .map(|group| group.title.as_str())
    }
    // The key of its WireGuard technology, when that technology is online.
    fn wireguard_key(&self, technologies: &HashMap<u32, TechnologyKind>) -> Option<&str> {
        self.technologies
            .iter()
            .filter(|technology| technology.status == ServerStatus::Online)
            .filter(|technology| {
                technologies.get(&technology.id) == Some(&TechnologyKind::WireGuardUdp)
            })
            .flat_map(|technology| &technology.metadata)
            .find(|metadata| metadata.name == MetadataName::PublicKey)
            .map(|metadata| metadata.value.as_str())
            .filter(|key| is_wireguard_key(key))
    }
}

pub fn parse(body: &[u8]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let list: List = decode_json(body)?;
    let groups: HashMap<u32, Group> = list
        .groups
        .into_iter()
        .map(|mut group| {
            if group.kind.identifier == GroupKind::Region {
                group.title = group.title.replace(',', "");
            }
            (group.id, group)
        })
        .collect();
    let vpn_services: std::collections::HashSet<u32> = list
        .services
        .iter()
        .filter(|service| service.identifier == ServiceKind::Vpn)
        .map(|service| service.id)
        .collect();
    let locations: HashMap<u32, &Location> = list
        .locations
        .iter()
        .map(|location| (location.id, location))
        .collect();
    let technologies: HashMap<u32, TechnologyKind> = list
        .technologies
        .iter()
        .map(|technology| (technology.id, technology.identifier))
        .collect();
    let location_of = |server: &Server| {
        server
            .location_ids
            .first()
            .and_then(|id| locations.get(id).copied())
    };
    // A server listed under no region takes the region most of its
    // country's servers are listed under, the first by name on a tie.
    let mut region_counts: HashMap<&str, BTreeMap<&str, usize>> = HashMap::new();
    for server in &list.servers {
        if let (Some(region), Some(location)) = (server.region(&groups), location_of(server)) {
            *region_counts
                .entry(location.country.name.as_str())
                .or_default()
                .entry(region)
                .or_default() += 1;
        }
    }
    let country_region: HashMap<&str, &str> = region_counts
        .into_iter()
        .filter_map(|(country, counts)| {
            let best = counts.values().copied().max()?;
            let region = counts.into_iter().find(|(_, count)| *count == best)?.0;
            Some((country, region))
        })
        .collect();
    let codes = CountryCodes::new();
    let mut servers = Vec::new();
    for server in &list.servers {
        if server.status != ServerStatus::Online
            || server.ips.is_empty()
            || !server
                .service_ids
                .iter()
                .any(|id| vpn_services.contains(id))
        {
            continue;
        }
        let Some(location) = location_of(server) else {
            continue;
        };
        let Some(key) = server.wireguard_key(&technologies) else {
            continue;
        };
        let entries: Vec<IpAddr> = server
            .ips
            .iter()
            .filter(|ip| ip.kind == IpKind::Entry)
            .filter_map(|ip| ip.ip.ip.parse().ok())
            .collect();
        let mut row = base_server(&server.hostname, key);
        row.entry_ipv4 = entries.iter().find_map(|ip| match ip {
            IpAddr::V4(ip) => Some(*ip),
            IpAddr::V6(_) => None,
        });
        row.entry_ipv6 = entries.iter().find_map(|ip| match ip {
            IpAddr::V6(ip) => Some(*ip),
            IpAddr::V4(_) => None,
        });
        row.name = bounded(&server.name);
        row.country = bounded(&location.country.name);
        row.country_code = codes.code(&row.country);
        row.city = bounded(&location.country.city.name);
        row.region = bounded(
            server
                .region(&groups)
                .or_else(|| country_region.get(location.country.name.as_str()).copied())
                .unwrap_or(""),
        );
        row.categories = server
            .groups(&groups)
            .filter(|group| group.kind.identifier != GroupKind::Region)
            .map(|group| bounded(&group.title))
            .filter(|title| !title.is_empty())
            .collect();
        row.dedicated = server
            .groups(&groups)
            .any(|group| group.identifier == "legacy_dedicated_ip");
        servers.push(row);
    }
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vpn_providers::test_http::{MockHttp, answer};

    const KEY: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";

    fn list() -> String {
        weaver_json::json!({
            "groups": [
                {"id": 11, "identifier": "legacy_standard", "title": "Standard VPN servers",
                 "type": {"identifier": "legacy_group_category"}},
                {"id": 15, "identifier": "legacy_p2p", "title": "P2P",
                 "type": {"identifier": "legacy_group_category"}},
                {"id": 17, "identifier": "legacy_dedicated_ip", "title": "Dedicated IP",
                 "type": {"identifier": "legacy_group_category"}},
                {"id": 19, "identifier": "europe", "title": "Europe", "type": {"identifier": "regions"}},
                {"id": 23, "identifier": "asia_pacific", "title": "Asia, Pacific", "type": {"identifier": "regions"}}
            ],
            "services": [{"id": 1, "identifier": "vpn"}, {"id": 5, "identifier": "proxy"}],
            "locations": [
                {"id": 45, "country": {"name": "United Kingdom", "city": {"name": "London"}}},
                {"id": 70, "country": {"name": "Japan", "city": {"name": "Tokyo"}}}
            ],
            "technologies": [
                {"id": 3, "identifier": "openvpn_udp"},
                {"id": 35, "identifier": "wireguard_udp"}
            ],
            "servers": [
                {"name": "United Kingdom #1", "hostname": "uk1.nordvpn.com", "status": "online",
                 "location_ids": [45], "group_ids": [11, 15, 19], "service_ids": [1],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.1"}},
                         {"type": "entry", "ip": {"ip": "2a00::1"}},
                         {"type": "exit", "ip": {"ip": "185.0.0.99"}}],
                 "technologies": [
                    {"id": 3, "status": "online", "metadata": []},
                    {"id": 35, "status": "online", "metadata": [{"name": "public_key", "value": KEY}]}
                 ]},
                // Listed under no region: its country's region is taken.
                {"name": "United Kingdom #2", "hostname": "uk2.nordvpn.com", "status": "online",
                 "location_ids": [45], "group_ids": [17], "service_ids": [1],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.2"}}],
                 "technologies": [{"id": 35, "status": "online", "metadata": [{"name": "public_key", "value": KEY}]}]},
                // OpenVPN only.
                {"name": "United Kingdom #3", "hostname": "uk3.nordvpn.com", "status": "online",
                 "location_ids": [45], "group_ids": [19], "service_ids": [1],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.3"}}],
                 "technologies": [{"id": 3, "status": "online", "metadata": []}]},
                // WireGuard offline.
                {"name": "United Kingdom #4", "hostname": "uk4.nordvpn.com", "status": "online",
                 "location_ids": [45], "group_ids": [19], "service_ids": [1],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.4"}}],
                 "technologies": [{"id": 35, "status": "offline", "metadata": [{"name": "public_key", "value": KEY}]}]},
                // Server offline.
                {"name": "Japan #1", "hostname": "jp1.nordvpn.com", "status": "maintenance",
                 "location_ids": [70], "group_ids": [23], "service_ids": [1],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.5"}}],
                 "technologies": [{"id": 35, "status": "online", "metadata": [{"name": "public_key", "value": KEY}]}]},
                // Proxy only.
                {"name": "Japan #2", "hostname": "jp2.nordvpn.com", "status": "online",
                 "location_ids": [70], "group_ids": [23], "service_ids": [5],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.6"}}],
                 "technologies": [{"id": 35, "status": "online", "metadata": [{"name": "public_key", "value": KEY}]}]},
                // A malformed key.
                {"name": "Japan #3", "hostname": "jp3.nordvpn.com", "status": "online",
                 "location_ids": [70], "group_ids": [23], "service_ids": [1],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.7"}}],
                 "technologies": [{"id": 35, "status": "online", "metadata": [{"name": "public_key", "value": "%%"}]}]},
                {"name": "Japan #4", "hostname": "jp4.nordvpn.com", "status": "online",
                 "location_ids": [70], "group_ids": [23], "service_ids": [1],
                 "ips": [{"type": "entry", "ip": {"ip": "185.0.0.8"}}],
                 "technologies": [{"id": 35, "status": "online", "metadata": [{"name": "public_key", "value": KEY}]}]}
            ]
        })
        .to_string()
    }

    #[tokio::test]
    async fn online_wireguard_servers_become_rows() {
        let body = list();
        let http = MockHttp::default().on(URL, move |_| answer(200, body.clone()));
        let servers = NordVpn.fetch_servers(&http, None).await.unwrap();
        assert_eq!(
            servers
                .iter()
                .map(|row| row.hostname.as_str())
                .collect::<Vec<_>>(),
            vec!["uk1.nordvpn.com", "uk2.nordvpn.com", "jp4.nordvpn.com"]
        );
        let uk1 = &servers[0];
        assert_eq!(uk1.endpoint(), "185.0.0.1");
        assert_eq!(uk1.entry_ipv6, Some("2a00::1".parse().unwrap()));
        assert_eq!(uk1.name, "United Kingdom #1");
        assert_eq!(
            (uk1.country_code.as_str(), uk1.country.as_str()),
            ("UK", "United Kingdom")
        );
        assert_eq!(
            (uk1.region.as_str(), uk1.city.as_str()),
            ("Europe", "London")
        );
        assert_eq!(
            uk1.categories,
            vec!["Standard VPN servers".to_owned(), "P2P".to_owned()]
        );
        assert!(!uk1.dedicated);
        assert_eq!(uk1.public_key, KEY);
        let uk2 = &servers[1];
        assert_eq!(uk2.region, "Europe");
        assert!(uk2.dedicated);
        assert_eq!(uk2.categories, vec!["Dedicated IP".to_owned()]);
        assert_eq!(servers[2].region, "Asia Pacific");
    }
}
