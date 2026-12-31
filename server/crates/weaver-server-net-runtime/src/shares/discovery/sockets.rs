// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sockets a search asks with. Each is bound by a leg of the search's
// saved route, at an address of an interface that leg leaves through, and
// by nothing else.

use std::collections::HashSet;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use smb_share::discovery::{DiscoverySocket, MULTICAST_HOPS, SocketKind, SocketRefused};
use weaver_tunnel::pipe::{Dialer, LegGate, LocalUdp, Revocable};

use super::SearchOutcome;
use crate::proxies::{
    Consumer, EgressBinding, InterfaceAddress, InterfaceSnapshot, LegHealthState, LegPath,
    NetworkRuntime, SearchSocket,
};
use crate::servers::connectivity::SERVER_CONNECT_TIMEOUT;
use crate::shares::SHARE_CONNECTIONS;

// Servers answer both to the port that asked, so neither joins its group.
const KINDS: [SocketKind; 2] = [SocketKind::MdnsV4, SocketKind::WsDiscoveryV4];

// What the host gives a search: its interfaces, and the sockets a leg binds.
pub trait SearchHost: Send + Sync + 'static {
    fn interfaces(&self) -> InterfaceSnapshot;
    // A socket for `kind`, bound by `leg` at `address` on a port of the
    // system's choosing.
    fn bind(
        &self,
        leg: &dyn Dialer,
        kind: SocketKind,
        address: Ipv4Addr,
    ) -> Result<Box<dyn DiscoverySocket>, SocketRefused>;
}

pub struct RouteSockets {
    network: Arc<NetworkRuntime>,
}

impl RouteSockets {
    pub fn new(network: Arc<NetworkRuntime>) -> Self {
        Self { network }
    }
}

impl SearchHost for RouteSockets {
    fn interfaces(&self) -> InterfaceSnapshot {
        self.network.interfaces()
    }

    fn bind(
        &self,
        leg: &dyn Dialer,
        _kind: SocketKind,
        address: Ipv4Addr,
    ) -> Result<Box<dyn DiscoverySocket>, SocketRefused> {
        let LocalUdp { socket, gate } = leg
            .bind_local_udp(SocketAddr::from((address, 0)))
            .ok_or(SocketRefused::Closed)?
            .map_err(|error| refused(&error))?;
        gate.check().map_err(|_| SocketRefused::Closed)?;
        let socket = tokio::net::UdpSocket::from_std(socket).map_err(|error| refused(&error))?;
        socket
            .set_multicast_ttl_v4(u32::from(MULTICAST_HOPS))
            .map_err(|error| refused(&error))?;
        Ok(Box::new(LegSocket { socket, gate }))
    }
}

// A leg's own socket. It sends and hands over nothing once the leg is
// revoked.
struct LegSocket {
    socket: tokio::net::UdpSocket,
    gate: LegGate,
}

#[async_trait::async_trait]
impl DiscoverySocket for LegSocket {
    async fn send_to(&mut self, datagram: &[u8], to: SocketAddr) -> Result<(), SocketRefused> {
        self.gate.check().map_err(|_| SocketRefused::Closed)?;
        self.socket
            .send_to(datagram, to)
            .await
            .map(|_| ())
            .map_err(|error| refused(&error))
    }

    async fn recv_from(&mut self, buf: &mut [u8]) -> Result<(usize, SocketAddr), SocketRefused> {
        loop {
            let received = self.socket.recv_from(buf).await;
            self.gate.check().map_err(|_| SocketRefused::Closed)?;
            match received {
                Err(error) if of_an_earlier_send(&error) => {}
                received => return received.map_err(|error| refused(&error)),
            }
        }
    }
}

// What a socket reports of a datagram it sent before, while it still
// receives.
fn of_an_earlier_send(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

fn refused(error: &io::Error) -> SocketRefused {
    match error.kind() {
        io::ErrorKind::PermissionDenied => SocketRefused::NotPermitted,
        io::ErrorKind::NetworkDown => SocketRefused::NetworkDown,
        io::ErrorKind::HostUnreachable
        | io::ErrorKind::NetworkUnreachable
        | io::ErrorKind::AddrNotAvailable => SocketRefused::Unreachable,
        _ => SocketRefused::Closed,
    }
}

pub(super) struct Opened {
    pub(super) sockets: Vec<(SocketKind, Box<dyn DiscoverySocket>)>,
    pub(super) sent: Sent,
}

// Whether any of a search's sockets got a question out.
#[derive(Clone)]
pub(super) struct Sent {
    any: Arc<AtomicBool>,
    legs: Vec<Arc<Revocable>>,
}

pub(super) enum Sending {
    Sent,
    Refused,
    // The route changed under the search before it asked.
    RouteLost,
}

impl Sent {
    pub(super) fn sending(&self) -> Sending {
        if self.any.load(Ordering::Acquire) {
            Sending::Sent
        } else if self.legs.iter().all(|leg| leg.is_revoked()) {
            Sending::RouteLost
        } else {
            Sending::Refused
        }
    }
}

// Opens the sockets of one search: for each leg of its route that is up, one
// per question on each network the leg's egress reaches. A route with a
// proxy on it opens none.
pub(super) fn open(
    network: &Arc<NetworkRuntime>,
    host: &dyn SearchHost,
) -> Result<Opened, SearchOutcome> {
    let route = network
        .route(
            Consumer::ShareDiscovery,
            SHARE_CONNECTIONS,
            SERVER_CONNECT_TIMEOUT,
        )
        .map_err(|_| SearchOutcome::RouteDown)?;
    let legs: Vec<(u32, Arc<Revocable>)> = {
        let legs = route.legs.read().expect("network route legs");
        if legs.iter().any(|leg| match leg.definition.path {
            LegPath::Direct => false,
            LegPath::Ladder { .. } => true,
        }) {
            return Err(SearchOutcome::RouteCannotDiscover);
        }
        let up: HashSet<usize> = route
            .weighted
            .allocations()
            .into_iter()
            .filter(|leg| match leg.health {
                LegHealthState::Up | LegHealthState::Probing => true,
                LegHealthState::Down(_) | LegHealthState::Blocked(_) => false,
            })
            .map(|leg| leg.position)
            .collect();
        legs.iter()
            .enumerate()
            .filter(|(position, leg)| up.contains(position) && !leg.stage.is_revoked())
            .map(|(_, leg)| (leg.definition.egress_id, Arc::clone(&leg.stage)))
            .collect()
    };
    if legs.is_empty() {
        return Err(SearchOutcome::RouteDown);
    }
    let interfaces = host.interfaces();
    let ledger = network.search_sockets();
    let any = Arc::new(AtomicBool::new(false));
    let mut asked = HashSet::new();
    let mut sockets: Vec<(SocketKind, Box<dyn DiscoverySocket>)> = Vec::new();
    for (egress, leg) in &legs {
        let Some(egress) = network.egress_configuration(*egress) else {
            continue;
        };
        for own in searched(&egress.binding, &interfaces) {
            let IpAddr::V4(address) = own.address else {
                continue;
            };
            if !asked.insert(address) {
                continue;
            }
            for kind in KINDS {
                let Some(charge) = ledger.take() else {
                    tracing::debug!(%address, "SMB server search holds all the sockets it may");
                    continue;
                };
                match host.bind(leg.as_ref(), kind, address) {
                    Ok(socket) => sockets.push((
                        kind,
                        Box::new(NetworkSocket {
                            socket,
                            kind,
                            own: own.clone(),
                            sent: Arc::clone(&any),
                            _charge: charge,
                        }),
                    )),
                    Err(error) => {
                        tracing::debug!(%address, ?kind, %error, "SMB server search bind failed");
                    }
                }
            }
        }
    }
    if sockets.is_empty() {
        return Err(SearchOutcome::SocketRefused);
    }
    Ok(Opened {
        sockets,
        sent: Sent {
            any,
            legs: legs.into_iter().map(|(_, leg)| leg).collect(),
        },
    })
}

// The addresses a search asks from on an egress: one the host holds on a
// private or link-local network with other hosts on it.
fn searched(binding: &EgressBinding, interfaces: &InterfaceSnapshot) -> Vec<InterfaceAddress> {
    interfaces
        .interfaces
        .iter()
        .filter(|interface| interface.up)
        .flat_map(|interface| {
            interface.addresses.iter().filter(move |own| match binding {
                EgressBinding::System => true,
                EgressBinding::Interface { name } => *name == interface.name,
                EgressBinding::SourceAddress { address } => *address == own.address,
            })
        })
        .filter(|own| match own.address {
            IpAddr::V4(address) => {
                own.usable()
                    && (address.is_private() || address.is_link_local())
                    && own.prefix.is_some_and(|prefix| prefix < 32)
            }
            IpAddr::V6(_) => false,
        })
        .cloned()
        .collect()
}

// One socket of a search, held to its own group and its own network: it
// sends to the group alone, and hands over only what came from the network
// its address is on. Its charge ends with it.
struct NetworkSocket {
    socket: Box<dyn DiscoverySocket>,
    kind: SocketKind,
    own: InterfaceAddress,
    sent: Arc<AtomicBool>,
    _charge: SearchSocket,
}

#[async_trait::async_trait]
impl DiscoverySocket for NetworkSocket {
    async fn send_to(&mut self, datagram: &[u8], to: SocketAddr) -> Result<(), SocketRefused> {
        if to != self.kind.group() {
            return Err(SocketRefused::NotPermitted);
        }
        self.socket.send_to(datagram, to).await?;
        self.sent.store(true, Ordering::Release);
        Ok(())
    }

    async fn recv_from(&mut self, buf: &mut [u8]) -> Result<(usize, SocketAddr), SocketRefused> {
        loop {
            let (length, from) = self.socket.recv_from(buf).await?;
            if self.own.shares_network(from.ip()) {
                return Ok((length, from));
            }
        }
    }
}
