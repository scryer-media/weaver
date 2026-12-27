// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::persistence::sql_runtime::SqlConn;
use std::{net::SocketAddr, time::Duration};
use weaver_i2p_router::{Family, RouteKey, driver, relay, tcp};
use weaver_server_base::runtime::hardware_profile::{I2pAllowance, I2pMemory};

/// One bit of operator intent for each independently tunable resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Automatic {
    pub memory: bool,
    pub tcp: bool,
    pub udp: bool,
    pub addresses: bool,
}

impl Default for Automatic {
    fn default() -> Self {
        Self {
            memory: true,
            tcp: true,
            udp: true,
            addresses: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Reachability {
    #[default]
    Auto,
    Published,
    Firewalled,
}

impl Reachability {
    /// The choice as it is stored.
    const fn code(self) -> i32 {
        match self {
            Self::Auto => 0,
            Self::Published => 1,
            Self::Firewalled => 2,
        }
    }

    fn from_code(code: i32) -> I2pResult<Self> {
        Ok(match code {
            0 => Self::Auto,
            1 => Self::Published,
            2 => Self::Firewalled,
            _ => return Err(refused()),
        })
    }
}

/// The relay's address family as it is stored.
const fn family_code(family: Family) -> i64 {
    match family {
        Family::V4 => 4,
        Family::V6 => 6,
    }
}

fn family_from_code(code: i64) -> I2pResult<Family> {
    Ok(match code {
        4 => Family::V4,
        6 => Family::V6,
        _ => return Err(refused()),
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    pub router: driver::Settings,
    pub automatic: Automatic,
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
            automatic: Automatic::default(),
            reachability: Reachability::Auto,
            listen_port: None,
            public_endpoint: None,
            dns_profile_id: None,
            inherit_inbound: true,
            inherit_outbound: true,
        }
    }
}

fn number<T: TryFrom<i64>>(row: &SqlRow, column: &str) -> I2pResult<T> {
    row.i64(column)
        .map_err(storage)?
        .try_into()
        .map_err(|_| refused())
}

fn optional<T: TryFrom<i64>>(row: &SqlRow, column: &str) -> I2pResult<Option<T>> {
    row.opt_i64(column)
        .map_err(storage)?
        .map(|n| n.try_into().map_err(|_| refused()))
        .transpose()
}

fn flag(row: &SqlRow, column: &str) -> I2pResult<bool> {
    match row.i32(column).map_err(storage)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(refused()),
    }
}

impl Settings {
    /// Read only the allowance required to plan memory for a built-in route.
    pub async fn i2p_memory(db: &StoreDatastore) -> I2pResult<I2pMemory> {
        let row = Sql::fetch_optional(
            db.read_exec(),
            "SELECT memory_mib FROM i2p_router_settings WHERE id = 1 AND auto_memory = 0",
            &[],
        )
        .await
        .map_err(storage)?;
        let Some(row) = row else {
            return Ok(I2pMemory::Automatic);
        };
        let mib = number(&row, "memory_mib")?;
        if !weaver_i2p_router::budget::valid_memory_mib(mib) {
            return Err(refused());
        }
        Ok(I2pMemory::Manual(mib))
    }

    /// Resolve on a copy so changing profiles never persists a derived value.
    /// A manual budget is held to the ceiling the memory plan fitted.
    pub fn with_allowance(mut self, policy: I2pAllowance) -> Self {
        let policy = if self.automatic.memory {
            policy
        } else {
            policy.with_memory(policy.ceiling_mib(self.router.memory_mib))
        };
        self.router.memory_mib = policy.memory_mib;
        if self.automatic.tcp {
            self.router.limits.links = policy.links;
        }
        if self.automatic.udp {
            self.router.udp_links = policy.udp_links;
        }
        if self.automatic.addresses {
            self.router.addresses = policy.addresses;
        }
        self.router.workers = policy.workers;
        self
    }

    pub fn validate(&self) -> I2pResult<()> {
        let mut router = self.router;
        if self.automatic.memory {
            // A dormant value from a wider host must fit the stored range.
            // Validate the active budget on a copy so unrelated edits keep it.
            if !(64..=4096).contains(&router.memory_mib) {
                return Err(refused());
            }
            router.memory_mib = I2pAllowance::default().memory_mib;
        }
        router.validate().map_err(|_| refused())?;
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
            || self.dns_profile_id.is_some_and(|id| id < 0)
            || self
                .router
                .relay
                .is_some_and(|r| !r.stop_after.subsec_nanos().is_multiple_of(1_000_000))
        {
            return Err(refused());
        }
        Ok(())
    }

    fn decode(row: SqlRow) -> I2pResult<Self> {
        let relay = if flag(&row, "relaying")? {
            Some(relay::Options {
                family: family_from_code(row.i64("relay_family").map_err(storage)?)?,
                share_percent: number(&row, "relay_share_percent")?,
                max_tunnels: number(&row, "relay_max_tunnels")?,
                stop_after: Duration::from_millis(number(&row, "relay_stop_ms")?),
            })
        } else {
            None
        };
        let value = Self {
            automatic: Automatic {
                memory: flag(&row, "auto_memory")?,
                tcp: flag(&row, "auto_tcp")?,
                udp: flag(&row, "auto_udp")?,
                addresses: flag(&row, "auto_addresses")?,
            },
            router: driver::Settings {
                workers: driver::Settings::default().workers,
                routers: driver::Settings::default().routers,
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
            reachability: Reachability::from_code(row.i32("reachability").map_err(storage)?)?,
            listen_port: optional(&row, "listen_port")?,
            public_endpoint: match (
                row.opt_bytes("public_route").map_err(storage)?,
                row.opt_text("public_endpoint").map_err(storage)?,
            ) {
                (None, None) => None,
                (Some(route), Some(address)) => Some((
                    RouteKey(route.try_into().map_err(|_| refused())?),
                    address.parse().map_err(|_| refused())?,
                )),
                _ => return Err(refused()),
            },
            dns_profile_id: optional(&row, "dns_profile_id")?,
        };
        value.validate()?;
        Ok(value)
    }

    /// Check the replacement row before committing a logical restore. A
    /// manual memory limit valid on the source can exceed this host's limit.
    pub async fn validate_restored(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
        if let Some(row) = conn.fetch_all(READ_SETTINGS, &[]).await?.pop() {
            Self::decode(row).map_err(|_| StateError::I2p(I2pFault::Refused))?;
        }
        Ok(())
    }
}

const READ_SETTINGS: &str =
    "SELECT bandwidth_in_kib, bandwidth_out_kib, inherit_inbound, inherit_outbound,
     memory_mib, tcp_max_links, udp_max_links, max_addresses, ipv4, ipv6, listen_port,
     auto_memory, auto_tcp, auto_udp, auto_addresses,
     public_route, public_endpoint,
     reachability, relaying, relay_family, relay_share_percent, relay_max_tunnels,
     relay_stop_ms, dns_profile_id FROM i2p_router_settings WHERE id = 1";

impl SqlRouterStore {
    pub async fn settings(&self) -> I2pResult<Settings> {
        Sql::fetch_optional(self.db.read_exec(), READ_SETTINGS, &[])
            .await
            .map_err(storage)?
            .map(Settings::decode)
            .transpose()
            .map(Option::unwrap_or_default)
    }

    pub async fn save_settings(&self, value: &Settings) -> I2pResult<()> {
        value.validate()?;
        let (sql, args) = upsert(value);
        Sql::execute(self.db.write_exec(), &sql, &args)
            .await
            .map_err(storage)?;
        Ok(())
    }
}

/// The statement that writes the whole settings row, and its values.
fn upsert(value: &Settings) -> (String, Vec<Arg>) {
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
        ("auto_memory", Arg::I32(i32::from(value.automatic.memory))),
        ("auto_tcp", Arg::I32(i32::from(value.automatic.tcp))),
        ("auto_udp", Arg::I32(i32::from(value.automatic.udp))),
        (
            "auto_addresses",
            Arg::I32(i32::from(value.automatic.addresses)),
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
        ("reachability", Arg::I32(value.reachability.code())),
        ("relaying", Arg::I32(i32::from(s.relay.is_some()))),
        ("relay_family", Arg::I64(family_code(r.family))),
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
    (sql, args)
}

/// Whether the operator has confirmed a route and a DNS profile for the
/// built-in router, which it needs once before it is first enabled.
pub async fn first_enable_confirmed(tx: &mut SqlTx<'_>) -> Result<bool, StateError> {
    Ok(tx
        .fetch_optional(
            "SELECT 1 AS held FROM i2p_first_enable WHERE id = 1 AND confirmed = 1",
            &[],
        )
        .await?
        .is_some())
}

/// Keep that the operator has confirmed, with the DNS profile chosen. The
/// caller saves the route in the same transaction.
pub async fn confirm_first_enable(
    tx: &mut SqlTx<'_>,
    dns_profile_id: u32,
) -> Result<(), StateError> {
    tx.execute(
        "INSERT INTO i2p_first_enable (id, confirmed) VALUES (1, 1)
         ON CONFLICT (id) DO UPDATE SET confirmed = excluded.confirmed",
        &[],
    )
    .await?;
    let id = i64::from(dns_profile_id);
    let kept = tx
        .execute(
            "UPDATE i2p_router_settings SET dns_profile_id = {} WHERE id = 1",
            &[Arg::I64(id)],
        )
        .await?;
    if kept == 0 {
        let (sql, args) = upsert(&Settings {
            dns_profile_id: Some(id),
            ..Settings::default()
        });
        tx.execute(&sql, &args).await?;
    }
    Ok(())
}
