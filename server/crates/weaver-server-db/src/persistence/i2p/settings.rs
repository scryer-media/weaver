// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::{net::SocketAddr, time::Duration};
use weaver_i2p_router::{Family, RouteKey, driver, relay, tcp};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Reachability {
    #[default]
    Auto,
    Published,
    Firewalled,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    pub router: driver::Settings,
    pub reachability: Reachability,
    pub listen_port: Option<u16>,
    /// An operator assertion bound to its exact saved path. This is never
    /// populated from the last identity or a host interface address.
    pub public_endpoint: Option<(RouteKey, SocketAddr)>,
    pub dns_profile_id: Option<i64>,
    pub inherit_inbound: bool,
    pub inherit_outbound: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            router: driver::Settings::default(),
            reachability: Reachability::Auto,
            listen_port: None,
            public_endpoint: None,
            dns_profile_id: None,
            inherit_inbound: true,
            inherit_outbound: true,
        }
    }
}

fn number<T: TryFrom<i64>>(row: &SqlRow, column: &str) -> io::Result<T> {
    row.i64(column)
        .map_err(storage)?
        .try_into()
        .map_err(|_| invalid())
}

fn optional<T: TryFrom<i64>>(row: &SqlRow, column: &str) -> io::Result<Option<T>> {
    row.opt_i64(column)
        .map_err(storage)?
        .map(|n| n.try_into().map_err(|_| invalid()))
        .transpose()
}

fn flag(row: &SqlRow, column: &str) -> io::Result<bool> {
    match row.i32(column).map_err(storage)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid()),
    }
}

impl Settings {
    pub fn validate(&self) -> io::Result<()> {
        self.router.validate().map_err(|_| invalid())?;
        if self.listen_port.is_some_and(|port| port < 1024)
            || self.public_endpoint.is_some_and(|(_, addr)| {
                addr.port() < 1024
                    || addr.ip().is_unspecified()
                    || addr.ip().is_loopback()
                    || addr.ip().is_multicast()
                    || matches!(addr,SocketAddr::V6(ip) if ip.flowinfo()!=0 || ip.scope_id()!=0)
                    || self
                        .router
                        .relay
                        .is_some_and(|options| Family::of(&addr) != options.family)
            })
            || self.dns_profile_id.is_some_and(|id| id <= 0)
            || self
                .router
                .relay
                .is_some_and(|r| !r.stop_after.subsec_nanos().is_multiple_of(1_000_000))
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn decode(row: SqlRow) -> io::Result<Self> {
        let relay = if flag(&row, "relaying")? {
            Some(relay::Options {
                family: match row.i64("relay_family").map_err(storage)? {
                    4 => Family::V4,
                    6 => Family::V6,
                    _ => return Err(invalid()),
                },
                share_percent: number(&row, "relay_share_percent")?,
                max_tunnels: number(&row, "relay_max_tunnels")?,
                stop_after: Duration::from_millis(number(&row, "relay_stop_ms")?),
            })
        } else {
            None
        };
        let value = Self {
            router: driver::Settings {
                limits: tcp::Limits {
                    links: number(&row, "tcp_max_links")?,
                    inbound_kib: optional(&row, "bandwidth_in_kib")?,
                    outbound_kib: optional(&row, "bandwidth_out_kib")?,
                },
                memory_mib: number(&row, "memory_mib")?,
                udp_links: number(&row, "udp_max_links")?,
                addresses: number(&row, "max_addresses")?,
                ipv4: flag(&row, "ipv4")?,
                ipv6: flag(&row, "ipv6")?,
                relay,
            },
            inherit_inbound: flag(&row, "inherit_inbound")?,
            inherit_outbound: flag(&row, "inherit_outbound")?,
            reachability: match row.i32("reachability").map_err(storage)? {
                0 => Reachability::Auto,
                1 => Reachability::Published,
                2 => Reachability::Firewalled,
                _ => return Err(invalid()),
            },
            listen_port: optional(&row, "listen_port")?,
            public_endpoint: match (
                row.opt_bytes("public_route").map_err(storage)?,
                row.opt_text("public_endpoint").map_err(storage)?,
            ) {
                (None, None) => None,
                (Some(route), Some(address)) => Some((
                    RouteKey(route.try_into().map_err(|_| invalid())?),
                    address.parse().map_err(|_| invalid())?,
                )),
                _ => return Err(invalid()),
            },
            dns_profile_id: optional(&row, "dns_profile_id")?,
        };
        value.validate()?;
        Ok(value)
    }
}

impl SqlRouterStore {
    pub async fn settings(&self) -> io::Result<Settings> {
        Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT bandwidth_in_kib, bandwidth_out_kib, inherit_inbound, inherit_outbound,
             memory_mib, tcp_max_links, udp_max_links, max_addresses, ipv4, ipv6, listen_port,
             public_route, public_endpoint,
             reachability, relaying, relay_family, relay_share_percent, relay_max_tunnels,
             relay_stop_ms, dns_profile_id FROM i2p_router_settings WHERE id = 1",
            &[],
        )
        .await
        .map_err(storage)?
        .map(Settings::decode)
        .transpose()
        .map(Option::unwrap_or_default)
    }

    pub async fn save_settings(&self, value: &Settings) -> io::Result<()> {
        value.validate()?;
        let s = value.router;
        let r = s.relay.unwrap_or_default();
        let fields = [
            (
                "bandwidth_in_kib",
                Arg::OptI64(s.limits.inbound_kib.map(i64::from)),
            ),
            (
                "bandwidth_out_kib",
                Arg::OptI64(s.limits.outbound_kib.map(i64::from)),
            ),
            (
                "inherit_inbound",
                Arg::I32(i32::from(value.inherit_inbound)),
            ),
            (
                "inherit_outbound",
                Arg::I32(i32::from(value.inherit_outbound)),
            ),
            ("memory_mib", Arg::I64(s.memory_mib.into())),
            ("tcp_max_links", Arg::I64(s.limits.links.into())),
            ("udp_max_links", Arg::I64(s.udp_links.into())),
            ("max_addresses", Arg::I64(s.addresses.into())),
            ("ipv4", Arg::I32(i32::from(s.ipv4))),
            ("ipv6", Arg::I32(i32::from(s.ipv6))),
            ("listen_port", Arg::OptI64(value.listen_port.map(i64::from))),
            (
                "public_route",
                Arg::OptBytes(value.public_endpoint.map(|(key, _)| key.0.to_vec())),
            ),
            (
                "public_endpoint",
                Arg::OptText(value.public_endpoint.map(|(_, addr)| addr.to_string())),
            ),
            (
                "reachability",
                Arg::I32(match value.reachability {
                    Reachability::Auto => 0,
                    Reachability::Published => 1,
                    Reachability::Firewalled => 2,
                }),
            ),
            ("relaying", Arg::I32(i32::from(s.relay.is_some()))),
            (
                "relay_family",
                Arg::I64(match r.family {
                    Family::V4 => 4,
                    Family::V6 => 6,
                }),
            ),
            ("relay_share_percent", Arg::I64(r.share_percent.into())),
            ("relay_max_tunnels", Arg::I64(r.max_tunnels.into())),
            ("relay_stop_ms", Arg::I64(r.stop_after.as_millis() as i64)),
            ("dns_profile_id", Arg::OptI64(value.dns_profile_id)),
        ];
        let (columns, args): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
        let names = columns.join(",");
        let placeholders = std::iter::repeat_n("{}", args.len())
            .collect::<Vec<_>>()
            .join(",");
        let updates = columns
            .iter()
            .map(|col| format!("{col}=excluded.{col}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "INSERT INTO i2p_router_settings (id,{names}) VALUES (1,{placeholders})
            ON CONFLICT (id) DO UPDATE SET {updates}"
        );
        Sql::execute(self.db.write_exec(), &sql, &args)
            .await
            .map_err(storage)?;
        Ok(())
    }
}
