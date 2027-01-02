// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Socket construction at the bottom of an outbound route.

use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
    num::NonZeroU32,
    sync::Arc,
    time::Duration,
};

use socket2::{Domain, Protocol, Socket, TcpKeepalive, Type};

use crate::send_buffer::SendBuffer;

mod mtu;
mod multicast;
pub use multicast::MulticastSocket;

// Binding is exclusive: choosing a device leaves source selection to the kernel.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum SocketEgress {
    #[default]
    System,
    Interface(String),
    SourceAddress(IpAddr),
}

// Why an egress gives no socket, where the system itself refused nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EgressFault {
    #[error("interface name must be nonempty and contain no NUL")]
    InterfaceName,
    #[error("source and destination address families differ")]
    FamiliesDiffer,
    #[error("source address must be a unicast host address")]
    SourceNotUnicast,
    // The kernel keeps device binding for privileged processes.
    #[cfg(target_os = "linux")]
    #[error("interface binding needs Linux 5.7 or CAP_NET_RAW")]
    BindDenied,
    #[cfg(target_os = "android")]
    #[error(
        "interface binding needs a kernel that allows it without privilege; use a source address"
    )]
    BindDenied,
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    #[error("interface binding is not supported on this platform; use a source address")]
    Unsupported,
    #[cfg(unix)]
    #[error("invalid interface name")]
    InvalidName,
    #[cfg(unix)]
    #[error("egress interface does not exist")]
    NoInterface,
    #[error("joined the multicast groups on no interface")]
    NoMulticastInterface,
}

#[derive(Default)]
struct InterfaceFamilies {
    at: Option<std::time::Instant>,
    monitored: bool,
    families: std::collections::HashSet<(String, bool)>,
}
static INTERFACE_FAMILIES: std::sync::OnceLock<std::sync::RwLock<InterfaceFamilies>> =
    std::sync::OnceLock::new();

// Publish the health monitor's already validated address families for socket filtering.
pub fn cache_interface_families(families: impl IntoIterator<Item = (String, bool)>) {
    let cache = INTERFACE_FAMILIES.get_or_init(Default::default);
    *cache.write().expect("interface families") = InterfaceFamilies {
        at: Some(std::time::Instant::now()),
        monitored: true,
        families: families.into_iter().collect(),
    };
}
fn interface_supports(name: &str, ipv4: bool) -> bool {
    let cache = INTERFACE_FAMILIES.get_or_init(Default::default);
    let snapshot = cache.read().expect("interface families");
    if snapshot.monitored
        || snapshot
            .at
            .is_some_and(|at| at.elapsed() < Duration::from_secs(5))
    {
        return snapshot
            .families
            .iter()
            .any(|(interface, family)| interface == name && *family == ipv4);
    }
    drop(snapshot);
    // Standalone users without a health monitor refresh at most once per interval.
    let mut snapshot = cache.write().expect("interface families");
    if snapshot
        .at
        .is_none_or(|at| at.elapsed() >= Duration::from_secs(5))
    {
        snapshot.families = if_addrs::get_if_addrs()
            .unwrap_or_default()
            .into_iter()
            .filter(|interface| {
                interface.is_oper_up()
                    && usable_address(interface.ip())
                    && address_flags(&interface.name, interface.ip()) == (false, false)
            })
            .map(|interface| {
                let ipv4 = interface.ip().is_ipv4();
                (interface.name, ipv4)
            })
            .collect();
        snapshot.at = Some(std::time::Instant::now());
    }
    snapshot
        .families
        .iter()
        .any(|(interface, family)| interface == name && *family == ipv4)
}

/// One IPv6 address an egress's sockets may leave from, with what libtorrent
/// reads of its interface to tell whether a listen socket on it reaches only
/// the local network (`expand_unspecified_address`, session_impl.cpp:288-345,
/// v2.0.15).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ipv6Source {
    pub ip: Ipv6Addr,
    /// Its interface is a loopback one: it holds a loopback address.
    pub loopback_interface: bool,
    /// Its interface is a point-to-point link.
    pub point_to_point: bool,
    /// Its interface holds the address IPv6 traffic toward a public address
    /// leaves from: it has an IPv6 internet route.
    pub internet_route: bool,
}

/// The IPv6 addresses an egress's sockets may leave from, and whether the
/// egress has an internet route of either family.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ipv6Sources {
    pub addresses: Vec<Ipv6Source>,
    pub any_internet_route: bool,
}

// Documentation addresses no host answers at: where a datagram toward one
// would leave from names the route toward the internet. Nothing is sent.
const PUBLIC_PROBE: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 9);
const PUBLIC_PROBE_V6: SocketAddr = SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
    9,
);

// One address of one interface, as the system lists it.
struct Listed {
    name: String,
    ip: IpAddr,
    up: bool,
    point_to_point: bool,
}

// The IPv6 sources of `egress` among `listed`, whose (deprecated,
// tentative) flags are `flags`, in the same order. libtorrent takes only an
// interface's preferred addresses, of an interface that is up
// (session_impl.cpp:299-322, enum_net.cpp:451, v2.0.15).
fn pick_ipv6_sources(
    egress: &SocketEgress,
    listed: &[Listed],
    flags: &[(bool, bool)],
    v6_source: Option<IpAddr>,
    any_internet_route: bool,
) -> Ipv6Sources {
    let holds = |name: &str, wanted: &dyn Fn(IpAddr) -> bool| {
        listed.iter().any(|l| l.name == name && wanted(l.ip))
    };
    let internet_interface = v6_source.and_then(|source| {
        listed
            .iter()
            .find(|l| l.ip == source)
            .map(|l| l.name.as_str())
    });
    let mut addresses: Vec<Ipv6Source> = Vec::new();
    for (l, &(deprecated, tentative)) in listed.iter().zip(flags) {
        let IpAddr::V6(ip) = l.ip else { continue };
        if !l.up || deprecated || tentative {
            continue;
        }
        let in_scope = match egress {
            SocketEgress::System => true,
            SocketEgress::Interface(name) => l.name == *name,
            SocketEgress::SourceAddress(source) => *source == l.ip,
        };
        if !in_scope || addresses.iter().any(|a| a.ip == ip) {
            continue;
        }
        addresses.push(Ipv6Source {
            ip,
            loopback_interface: holds(&l.name, &|ip: IpAddr| ip.is_loopback()),
            point_to_point: l.point_to_point,
            internet_route: internet_interface == Some(l.name.as_str()),
        });
    }
    Ipv6Sources {
        addresses,
        any_internet_route,
    }
}

impl SocketEgress {
    pub fn supports_address(&self, address: IpAddr) -> bool {
        match self {
            Self::SourceAddress(source) => source.is_ipv4() == address.is_ipv4(),
            Self::Interface(name) => interface_supports(name, address.is_ipv4()),
            Self::System => true,
        }
    }

    fn socket(&self, target: SocketAddr, kind: Type, protocol: Protocol) -> io::Result<Socket> {
        if let Self::Interface(name) = self
            && (name.is_empty() || name.as_bytes().contains(&0))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                EgressFault::InterfaceName,
            ));
        }
        if !self.supports_address(target.ip()) {
            return Err(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                EgressFault::FamiliesDiffer,
            ));
        }
        let socket = Socket::new(Domain::for_address(target), kind, Some(protocol))?;
        match self {
            Self::System => {}
            Self::SourceAddress(source) => {
                if source.is_unspecified() || source.is_multicast() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        EgressFault::SourceNotUnicast,
                    ));
                }
                socket.bind(&SocketAddr::new(*source, 0).into())?;
            }
            Self::Interface(name) => bind_interface(&socket, name, target.is_ipv6())?,
        }
        Ok(socket)
    }

    fn tcp_socket(&self, target: SocketAddr) -> io::Result<Socket> {
        let socket = self.socket(target, Type::STREAM, Protocol::TCP)?;
        socket.set_tcp_nodelay(true)?;
        // Keepalive is best-effort.
        let _ = socket.set_tcp_keepalive(
            &TcpKeepalive::new()
                .with_time(Duration::from_secs(60))
                .with_interval(Duration::from_secs(15)),
        );
        Ok(socket)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the egress socket a route's direct leg dials from"
    )]
    pub fn connect_blocking(&self, target: SocketAddr, timeout: Duration) -> io::Result<TcpStream> {
        let socket = self.tcp_socket(target)?;
        let result = socket.connect_timeout(&target.into(), timeout);
        Self::finish_blocking_connect(socket, target, result)
    }

    fn finish_blocking_connect(
        socket: Socket,
        target: SocketAddr,
        result: io::Result<()>,
    ) -> io::Result<TcpStream> {
        if let Err(error) = result {
            // A peer can send its greeting and close before connect's poll
            // wakes. socket2 reports POLLHUP without SO_ERROR as Other even
            // though TCP connected and the reply remains readable. Keep that
            // socket only when the kernel confirms the intended peer and no
            // pending error; real connect errors retain their original cause.
            let connected_hangup = error.kind() == io::ErrorKind::Other
                && error.raw_os_error().is_none()
                && socket.take_error().is_ok_and(|pending| pending.is_none())
                && socket
                    .peer_addr()
                    .is_ok_and(|peer| peer.as_socket() == Some(target));
            if !connected_hangup {
                return Err(error);
            }
        }
        Ok(socket.into())
    }

    // Dropping the connect future closes the bound socket without a detached dial.
    // The socket asks for `send_buffer` before it connects, when given one,
    // and what it got comes back with it.
    #[expect(
        clippy::disallowed_methods,
        reason = "the egress socket a route's direct leg dials from"
    )]
    pub async fn connect(
        &self,
        target: SocketAddr,
        send_buffer: Option<NonZeroU32>,
    ) -> io::Result<(tokio::net::TcpStream, Option<SendBuffer>)> {
        let socket = self.tcp_socket(target)?;
        let sized = send_buffer.map(|asked| SendBuffer::ask(&socket, asked));
        socket.set_nonblocking(true)?;
        let stream = tokio::net::TcpSocket::from_std_stream(socket.into())
            .connect(target)
            .await?;
        Ok((stream, sized))
    }

    // Bind a datagram socket for a tunnel peer of the supplied address family.
    pub fn bind_udp(&self, peer: SocketAddr) -> io::Result<UdpSocket> {
        let socket = self.udp_socket(peer)?;
        socket.set_nonblocking(true)?;
        Ok(socket.into())
    }

    fn udp_socket(&self, peer: SocketAddr) -> io::Result<Socket> {
        let socket = self.socket(peer, Type::DGRAM, Protocol::UDP)?;
        if !matches!(self, Self::SourceAddress(_)) {
            let unspecified = if peer.is_ipv4() {
                IpAddr::V4(Ipv4Addr::UNSPECIFIED)
            } else {
                IpAddr::V6(Ipv6Addr::UNSPECIFIED)
            };
            socket.bind(&SocketAddr::new(unspecified, 0).into())?;
        }
        Ok(socket)
    }

    // The address a datagram to `to` leaves this egress from: a socket bound
    // as the egress binds, connected to `to`, which sends nothing and fails
    // when no route reaches it.
    pub(crate) fn source_toward(&self, to: SocketAddr) -> io::Result<IpAddr> {
        let socket = UdpSocket::from(self.udp_socket(to)?);
        socket.connect(to)?;
        Ok(socket.local_addr()?.ip())
    }

    /// The IPv6 addresses this egress's sockets may leave from: each
    /// preferred address of an interface that is up, on the egress's device
    /// when it names one, or the source address it pins. Nothing is sent.
    pub fn ipv6_sources(&self) -> io::Result<Ipv6Sources> {
        if let Self::Interface(name) = self
            && (name.is_empty() || name.as_bytes().contains(&0))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                EgressFault::InterfaceName,
            ));
        }
        let listed: Vec<Listed> = if_addrs::get_if_addrs()?
            .into_iter()
            .map(|interface| Listed {
                up: interface.is_oper_up(),
                point_to_point: interface.is_p2p(),
                ip: interface.ip(),
                name: interface.name,
            })
            .collect();
        let v6_source = self.source_toward(PUBLIC_PROBE_V6).ok();
        let any_internet_route = v6_source.is_some() || self.source_toward(PUBLIC_PROBE).is_ok();
        let pairs: Vec<(&str, IpAddr)> = listed.iter().map(|l| (l.name.as_str(), l.ip)).collect();
        let flags = address_flags_many(&pairs);
        Ok(pick_ipv6_sources(
            self,
            &listed,
            &flags,
            v6_source,
            any_internet_route,
        ))
    }

    // Bind a datagram socket a direct leg's consumer sends from itself, on
    // `local`'s port: at the source address this egress pins, else at
    // `local`'s address, on the egress's device when it names one. A socket
    // bound at an IPv4 host address sends its multicast out of the interface
    // holding that address, never where the host routes multicast.
    pub(crate) fn bind_udp_at(&self, local: SocketAddr) -> io::Result<UdpSocket> {
        let (socket, local, _) = self.local_socket(local, Type::DGRAM, Protocol::UDP)?;
        if let IpAddr::V4(ip) = local.ip()
            && !ip.is_unspecified()
        {
            socket.set_multicast_if_v4(&ip)?;
        }
        socket.bind(&local.into())?;
        socket.set_nonblocking(true)?;
        Ok(socket.into())
    }

    /// A datagram socket bound as [`Self::bind_udp_at`] binds, and whether it
    /// takes IPv4 as well as IPv6. With `reuse` it binds on an address a
    /// socket bound before it may have left in use. Without, the bind fails
    /// on a port another socket of the family holds at any address, and a
    /// port the kernel chooses is one no socket of the family holds: with
    /// reuse a BSD kernel checks only the exact address, so a socket at the
    /// unspecified address shares its port with one at a host address, which
    /// then takes the datagrams sent to that address.
    pub fn bind_udp_reusing(
        &self,
        local: SocketAddr,
        reuse: bool,
    ) -> io::Result<(UdpSocket, bool)> {
        let (socket, local, dual_stack) = self.local_socket(local, Type::DGRAM, Protocol::UDP)?;
        #[cfg(not(windows))]
        socket.set_reuse_address(reuse)?;
        #[cfg(windows)]
        let _ = reuse;
        socket.bind(&local.into())?;
        socket.set_nonblocking(true)?;
        Ok((socket.into(), dual_stack))
    }

    /// A stream listener bound as [`Self::bind_udp_at`] binds a datagram
    /// socket. With `reuse` it binds on an address a listener before it may
    /// have left in use; without, as [`Self::bind_udp_reusing`] binds
    /// without. It asks for `send_buffer`, when given one, before it listens,
    /// so each connection it accepts has what it got.
    pub fn listen_tcp(
        &self,
        local: SocketAddr,
        reuse: bool,
        send_buffer: Option<NonZeroU32>,
    ) -> io::Result<(TcpListener, Option<SendBuffer>)> {
        let (socket, local, _) = self.local_socket(local, Type::STREAM, Protocol::TCP)?;
        socket.set_reuse_address(reuse)?;
        socket.bind(&local.into())?;
        let sized = send_buffer.map(|asked| SendBuffer::ask(&socket, asked));
        socket.listen(1024)?;
        socket.set_nonblocking(true)?;
        Ok((socket.into(), sized))
    }

    // An unbound socket for `local` as this egress binds it, the address it
    // binds at, and whether it takes IPv4 as well as IPv6.
    fn local_socket(
        &self,
        local: SocketAddr,
        kind: Type,
        protocol: Protocol,
    ) -> io::Result<(Socket, SocketAddr, bool)> {
        let local = match self {
            Self::SourceAddress(source) => SocketAddr::new(*source, local.port()),
            Self::System | Self::Interface(_) => local,
        };
        let socket = Socket::new(Domain::for_address(local), kind, Some(protocol))?;
        let mut dual_stack = false;
        if local.is_ipv6() && local.ip().is_unspecified() {
            match self {
                // On a device the unspecified IPv6 address keeps to IPv6 on
                // every host, as one socket cannot be held to the device for
                // both families everywhere; IPv4 is a socket of its own.
                Self::Interface(_) => socket.set_only_v6(true)?,
                // Elsewhere it takes IPv4 as well, whatever the host's
                // default, unless the host keeps the socket to IPv6.
                Self::System | Self::SourceAddress(_) => match socket.set_only_v6(false) {
                    Ok(()) => dual_stack = true,
                    Err(error) => {
                        tracing::debug!(%local, %error, "the host keeps the socket to IPv6 alone");
                    }
                },
            }
        }
        if let Self::Interface(name) = self {
            bind_interface(&socket, name, local.is_ipv6())?;
        }
        Ok((socket, local, dual_stack))
    }

    /// The egress held to the interface called `name`, which must exist.
    pub fn existing_interface(name: &str) -> io::Result<Self> {
        interface_index(name)?;
        Ok(Self::Interface(name.to_owned()))
    }
}

#[cfg(test)]
mod connect_tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    // Loopback is reached from loopback, by the host's own route or from a
    // pinned source address; a socket held to an IPv4 address has no route
    // to an IPv6 one.
    #[test]
    fn a_route_leaves_from_the_address_its_egress_pins() {
        let loopback = IpAddr::from(Ipv4Addr::LOCALHOST);
        let to = SocketAddr::new(loopback, 9);
        assert_eq!(SocketEgress::System.source_toward(to).unwrap(), loopback);
        let pinned = SocketEgress::SourceAddress(loopback);
        assert_eq!(pinned.source_toward(to).unwrap(), loopback);
        assert!(pinned.source_toward("[::1]:9".parse().unwrap()).is_err());
    }

    // A socket bound at an IPv4 host address, or at the source address its
    // egress pins, sends its multicast out of that address's interface; one
    // bound at no address leaves it to the host.
    #[test]
    fn a_socket_at_a_host_address_sends_its_multicast_from_there() {
        let loopback = Ipv4Addr::LOCALHOST;
        let pinned = SocketEgress::SourceAddress(loopback.into())
            .bind_udp_at(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
            .unwrap();
        assert_eq!(
            socket2::SockRef::from(&pinned).multicast_if_v4().unwrap(),
            loopback
        );
        let at = SocketEgress::System
            .bind_udp_at(SocketAddr::from((loopback, 0)))
            .unwrap();
        assert_eq!(
            socket2::SockRef::from(&at).multicast_if_v4().unwrap(),
            loopback
        );
        let anywhere = SocketEgress::System
            .bind_udp_at(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
            .unwrap();
        assert!(
            socket2::SockRef::from(&anywhere)
                .multicast_if_v4()
                .unwrap()
                .is_unspecified()
        );
    }

    // A socket bound at the unspecified IPv6 address takes IPv4 as well.
    #[test]
    fn an_unspecified_v6_socket_is_dual_stack() {
        let socket = SocketEgress::System
            .bind_udp_at("[::]:0".parse().unwrap())
            .unwrap();
        assert!(!socket2::SockRef::from(&socket).only_v6().unwrap());
    }

    // A socket on an interface at the unspecified IPv6 address keeps to
    // IPv6, held to the device.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn an_unspecified_v6_socket_on_an_interface_keeps_to_ipv6() {
        let device = if cfg!(target_os = "linux") {
            "lo"
        } else {
            "lo0"
        };
        let socket =
            match SocketEgress::Interface(device.into()).bind_udp_at("[::]:0".parse().unwrap()) {
                Ok(socket) => socket,
                // Binding to a device needs a privilege some Linux hosts withhold.
                Err(error) if error.kind() == io::ErrorKind::PermissionDenied => return,
                Err(error) => panic!("{error}"),
            };
        let socket = socket2::SockRef::from(&socket);
        assert!(socket.only_v6().unwrap());
        #[cfg(target_os = "macos")]
        {
            let name = std::ffi::CString::new(device).unwrap();
            // SAFETY: CString supplies the NUL-terminated name required by libc.
            let index = std::num::NonZeroU32::new(unsafe { libc::if_nametoindex(name.as_ptr()) });
            assert_eq!(socket.device_index_v6().unwrap(), index);
        }
        #[cfg(target_os = "linux")]
        assert_eq!(socket.device().unwrap().as_deref(), Some(device.as_bytes()));
    }

    // A local socket binds where it is asked, or at the pinned source
    // address on the port asked for.
    #[test]
    fn a_local_socket_binds_at_the_pinned_source() {
        let loopback = IpAddr::from(Ipv4Addr::LOCALHOST);
        let socket = SocketEgress::System
            .bind_udp_at(SocketAddr::new(loopback, 0))
            .unwrap();
        assert_eq!(socket.local_addr().unwrap().ip(), loopback);
        let socket = SocketEgress::SourceAddress(loopback)
            .bind_udp_at(SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0))
            .unwrap();
        assert_eq!(socket.local_addr().unwrap().ip(), loopback);
    }

    // A datagram socket on an address in use before takes IPv4 as well at
    // the unspecified IPv6 address, and says so; at an IPv4 address it
    // takes IPv4 alone.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "a loopback fixture")]
    fn a_reusing_datagram_socket_says_whether_it_takes_both_families() {
        let (socket, dual_stack) = SocketEgress::System
            .bind_udp_reusing("[::]:0".parse().unwrap(), true)
            .unwrap();
        assert!(dual_stack);
        let socket = socket2::SockRef::from(&socket);
        assert!(!socket.only_v6().unwrap());
        #[cfg(not(windows))]
        assert!(socket.reuse_address().unwrap());
        let loopback = IpAddr::from(Ipv4Addr::LOCALHOST);
        let (socket, dual_stack) = SocketEgress::System
            .bind_udp_reusing(SocketAddr::new(loopback, 0), false)
            .unwrap();
        assert!(!dual_stack);
        assert_eq!(socket.local_addr().unwrap().ip(), loopback);
        assert!(!socket2::SockRef::from(&socket).reuse_address().unwrap());
    }

    // Without reuse, a datagram socket or a listener at the unspecified
    // IPv4 address is refused a port a socket at a host address holds; with
    // reuse it shares it.
    #[cfg(not(windows))]
    #[test]
    #[expect(clippy::disallowed_methods, reason = "a loopback fixture")]
    fn without_reuse_a_port_held_at_a_host_address_is_refused() {
        let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let (held, _) = SocketEgress::System
            .bind_udp_reusing(loopback, false)
            .unwrap();
        let unspecified =
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, held.local_addr().unwrap().port()));
        let refused = SocketEgress::System
            .bind_udp_reusing(unspecified, false)
            .unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);

        let (held, _) = SocketEgress::System
            .listen_tcp(loopback, false, None)
            .unwrap();
        let unspecified =
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, held.local_addr().unwrap().port()));
        let refused = SocketEgress::System
            .listen_tcp(unspecified, false, None)
            .unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);
    }

    // A listener at the unspecified IPv6 address is dual stack, so it takes
    // an IPv4 peer.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "a loopback fixture")]
    fn a_listener_at_the_unspecified_v6_address_takes_an_ipv4_peer() {
        let (listener, _) = SocketEgress::System
            .listen_tcp("[::]:0".parse().unwrap(), true, None)
            .unwrap();
        let socket = socket2::SockRef::from(&listener);
        assert!(socket.reuse_address().unwrap());
        assert!(!socket.only_v6().unwrap());
        assert!(listener.local_addr().unwrap().ip().is_unspecified());
    }

    // A listener on an interface at the unspecified IPv6 address keeps to
    // IPv6; an egress held to an interface names one that exists.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    #[expect(clippy::disallowed_methods, reason = "a loopback fixture")]
    fn an_interface_listener_keeps_to_ipv6_on_an_existing_interface() {
        let device = if cfg!(target_os = "linux") {
            "lo"
        } else {
            "lo0"
        };
        assert_eq!(
            SocketEgress::existing_interface("weaver-none0")
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        let egress = SocketEgress::existing_interface(device).unwrap();
        assert_eq!(egress, SocketEgress::Interface(device.into()));
        let listener = match egress.listen_tcp("[::]:0".parse().unwrap(), false, None) {
            Ok((listener, _)) => listener,
            // Binding to a device needs a privilege some Linux hosts withhold.
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => return,
            Err(error) => panic!("{error}"),
        };
        assert!(socket2::SockRef::from(&listener).only_v6().unwrap());
    }

    // The IPv6 sources an egress may leave from are the preferred addresses
    // of interfaces that are up, in its scope, with what libtorrent reads of
    // their interface: whether it holds a loopback address, is a
    // point-to-point link, and holds the address the internet route leaves
    // from.
    #[test]
    fn the_ipv6_sources_are_the_preferred_addresses_of_interfaces_up_in_scope() {
        let at = |name: &str, ip: &str, up: bool, point_to_point: bool| Listed {
            name: name.into(),
            ip: ip.parse().unwrap(),
            up,
            point_to_point,
        };
        let listed = [
            at("lo0", "::1", true, false),
            at("lo0", "fe80::1", true, false),
            at("en0", "192.0.2.4", true, false),
            at("en0", "2001:db8::4", true, false),
            at("en0", "2001:db8::5", true, false),
            at("en0", "2001:db8::6", true, false),
            at("utun1", "fd00::9", true, true),
            at("en1", "2001:db8::8", false, false),
        ];
        // 2001:db8::5 is deprecated, 2001:db8::6 tentative.
        let flags = [
            (false, false),
            (false, false),
            (false, false),
            (false, false),
            (true, false),
            (false, true),
            (false, false),
            (false, false),
        ];
        let source = |ip: &str, loopback_interface, point_to_point, internet_route| Ipv6Source {
            ip: ip.parse().unwrap(),
            loopback_interface,
            point_to_point,
            internet_route,
        };
        let internet = Some("2001:db8::4".parse().unwrap());

        let all = pick_ipv6_sources(&SocketEgress::System, &listed, &flags, internet, true);
        assert_eq!(
            all,
            Ipv6Sources {
                addresses: vec![
                    source("::1", true, false, false),
                    source("fe80::1", true, false, false),
                    source("2001:db8::4", false, false, true),
                    source("fd00::9", false, true, false),
                ],
                any_internet_route: true,
            }
        );

        let on_tunnel = pick_ipv6_sources(
            &SocketEgress::Interface("utun1".into()),
            &listed,
            &flags,
            None,
            false,
        );
        assert_eq!(
            on_tunnel,
            Ipv6Sources {
                addresses: vec![source("fd00::9", false, true, false)],
                any_internet_route: false,
            }
        );

        let held = pick_ipv6_sources(
            &SocketEgress::SourceAddress("2001:db8::4".parse().unwrap()),
            &listed,
            &flags,
            internet,
            true,
        );
        assert_eq!(
            held.addresses,
            vec![source("2001:db8::4", false, false, true)]
        );
    }

    #[test]
    fn connected_hangup_preserves_the_peers_last_reply() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut peer, _) = listener.accept().unwrap();
            peer.write_all(b"502 Too Many Connections\r\n").unwrap();
        });
        let socket = SocketEgress::System.tcp_socket(target).unwrap();
        crate::test_support::loopback::connect_socket(&socket, target).unwrap();
        server.join().unwrap();

        // Inject the connect poll's synthesized hangup after the peer has
        // sent its reply and closed, without racing the operating system.
        let mut stream = SocketEgress::finish_blocking_connect(
            socket,
            target,
            Err(io::Error::other("no error set after POLLHUP")),
        )
        .unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap();
        assert_eq!(reply, "502 Too Many Connections\r\n");
    }

    #[test]
    fn an_unconnected_socket_does_not_hide_a_connect_error() {
        let target = "127.0.0.1:1".parse().unwrap();
        let socket = SocketEgress::System.tcp_socket(target).unwrap();
        let error = SocketEgress::finish_blocking_connect(
            socket,
            target,
            Err(io::Error::other("no error set after POLLHUP")),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "no error set after POLLHUP");
    }

    #[test]
    fn a_connected_socket_does_not_hide_a_real_connect_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        let socket = SocketEgress::System.tcp_socket(target).unwrap();
        crate::test_support::loopback::connect_socket(&socket, target).unwrap();
        let (_peer, _) = listener.accept().unwrap();
        let error = SocketEgress::finish_blocking_connect(
            socket,
            target,
            Err(io::Error::from(io::ErrorKind::ConnectionRefused)),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }
}

fn bind_interface(socket: &Socket, name: &str, ipv6: bool) -> io::Result<()> {
    if name.is_empty() || name.as_bytes().contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            EgressFault::InterfaceName,
        ));
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let _ = ipv6;
        socket.bind_device(Some(name.as_bytes())).map_err(|error| {
            if error.kind() == io::ErrorKind::PermissionDenied {
                io::Error::new(error.kind(), EgressFault::BindDenied)
            } else {
                error
            }
        })
    }
    #[cfg(target_os = "macos")]
    {
        let index = interface_index(name)?;
        if ipv6 {
            socket.bind_device_by_index_v6(Some(index))
        } else {
            socket.bind_device_by_index_v4(Some(index))
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let _ = (socket, ipv6);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            EgressFault::Unsupported,
        ))
    }
}

// The index of the interface called `name`.
#[cfg(unix)]
fn interface_index(name: &str) -> io::Result<std::num::NonZeroU32> {
    let name = std::ffi::CString::new(name)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, EgressFault::InvalidName))?;
    // SAFETY: CString supplies the NUL-terminated name required by libc.
    let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
    std::num::NonZeroU32::new(index)
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, EgressFault::NoInterface))
}

#[cfg(not(unix))]
fn interface_index(_name: &str) -> io::Result<std::num::NonZeroU32> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        EgressFault::Unsupported,
    ))
}

// Address flags used both by health discovery and address-race family filtering.
// Unknown IPv6 flags fail closed; IPv4 has no duplicate-address detection state.
pub fn address_flags(name: &str, address: IpAddr) -> (bool, bool) {
    if address.is_ipv4() {
        return (false, false);
    }
    NativeFlags::open().flags(name, address)
}

// [`address_flags`] for every `(interface, address)` pair, in order, from one
// read of the platform's address state: one parse of `/proc/net/if_inet6` on
// Linux and one ioctl socket on macOS, instead of one per address.
pub fn address_flags_many(addresses: &[(&str, IpAddr)]) -> Vec<(bool, bool)> {
    if addresses.iter().all(|(_, address)| address.is_ipv4()) {
        return vec![(false, false); addresses.len()];
    }
    let native = NativeFlags::open();
    addresses
        .iter()
        .map(|&(name, address)| {
            if address.is_ipv4() {
                (false, false)
            } else {
                native.flags(name, address)
            }
        })
        .collect()
}

// The platform's IPv6 address state, opened once and asked per address.
// Unknown flags fail closed as tentative.
struct NativeFlags {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    table: Option<Arc<AddressFlagTable>>,
    #[cfg(target_os = "macos")]
    socket: Option<std::os::fd::OwnedFd>,
}

impl NativeFlags {
    fn open() -> Self {
        Self {
            #[cfg(target_os = "linux")]
            table: std::fs::read_to_string("/proc/net/if_inet6")
                .ok()
                .map(|text| Arc::new(parse_if_inet6(&text))),
            #[cfg(target_os = "android")]
            table: host_address_flags(),
            #[cfg(target_os = "macos")]
            socket: macos_flags_socket(),
        }
    }

    fn flags(&self, name: &str, address: IpAddr) -> (bool, bool) {
        self.native(name, address).unwrap_or((false, true))
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn native(&self, name: &str, address: IpAddr) -> Option<(bool, bool)> {
        let IpAddr::V6(address) = address else {
            return Some((false, false));
        };
        self.table
            .as_ref()?
            .get(&(name.to_owned(), u128::from(address)))
            .copied()
    }

    #[cfg(target_os = "macos")]
    fn native(&self, name: &str, address: IpAddr) -> Option<(bool, bool)> {
        macos_address_flags(self.socket.as_ref()?, name, address)
    }

    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    fn native(&self, name: &str, address: IpAddr) -> Option<(bool, bool)> {
        native_address_flags(name, address)
    }
}

// IPv6 address flags keyed by interface and address, as
// (deprecated, tentative).
type AddressFlagTable = std::collections::HashMap<(String, u128), (bool, bool)>;

// The IPv6 address flags the host last reported, on a platform that keeps
// them from the process (Android refuses `/proc/net/if_inet6` and
// address netlink binds to apps). `None` until a report: every IPv6
// address then fails closed as tentative.
static HOST_ADDRESS_FLAGS: std::sync::RwLock<Option<Arc<AddressFlagTable>>> =
    std::sync::RwLock::new(None);

/// One IPv6 address's state, as the host reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostAddressFlags {
    pub interface: String,
    pub address: std::net::Ipv6Addr,
    pub deprecated: bool,
    pub tentative: bool,
}

/// Puts in force the IPv6 address state the host reports, replacing the
/// last report whole. Read only where the platform keeps that state from
/// the process; an address the report leaves out fails closed as
/// tentative. The first entry for an address on an interface wins.
pub fn set_host_address_flags(flags: &[HostAddressFlags]) {
    let table = host_flag_table(flags);
    *HOST_ADDRESS_FLAGS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(table));
}

fn host_flag_table(flags: &[HostAddressFlags]) -> AddressFlagTable {
    let mut table = AddressFlagTable::with_capacity(flags.len());
    for flag in flags {
        table
            .entry((flag.interface.clone(), u128::from(flag.address)))
            .or_insert((flag.deprecated, flag.tentative));
    }
    table
}

#[cfg_attr(not(target_os = "android"), allow(dead_code))]
fn host_address_flags() -> Option<Arc<AddressFlagTable>> {
    HOST_ADDRESS_FLAGS
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

// `/proc/net/if_inet6` rows keyed by interface and address, mapped to
// (deprecated, tentative). The first row for a pair wins.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_if_inet6(text: &str) -> std::collections::HashMap<(String, u128), (bool, bool)> {
    let mut table = std::collections::HashMap::new();
    for line in text.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields.len() != 6 {
            continue;
        }
        let (Ok(address), Ok(flags)) = (
            u128::from_str_radix(fields[0], 16),
            u32::from_str_radix(fields[4], 16),
        ) else {
            continue;
        };
        if fields[0].len() != 32 {
            continue;
        }
        table
            .entry((fields[5].to_owned(), address))
            .or_insert((flags & 0x20 != 0, flags & (0x40 | 0x08) != 0));
    }
    table
}

pub fn usable_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => !ip.is_unspecified() && !ip.is_multicast() && !ip.is_link_local(),
        IpAddr::V6(ip) => {
            !ip.is_unspecified()
                && !ip.is_multicast()
                && !ip.is_unicast_link_local()
                && !ip.is_unique_local()
        }
    }
}

#[cfg(target_os = "macos")]
fn macos_flags_socket() -> Option<std::os::fd::OwnedFd> {
    use std::os::fd::{FromRawFd, OwnedFd};
    // SAFETY: socket has no pointer arguments. OwnedFd closes it on every exit.
    let fd = unsafe { libc::socket(libc::AF_INET6, libc::SOCK_DGRAM, 0) };
    if fd < 0 {
        return None;
    }
    // SAFETY: fd is the newly created, uniquely owned descriptor above.
    Some(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "macos")]
fn macos_address_flags(
    fd: &std::os::fd::OwnedFd,
    name: &str,
    address: IpAddr,
) -> Option<(bool, bool)> {
    use std::os::fd::AsRawFd;
    let IpAddr::V6(address) = address else {
        return Some((false, false));
    };
    // Darwin in6_ifreq: IFNAMSIZ followed by the 272-byte, u64-aligned union.
    #[repr(C)]
    union Value {
        address: libc::sockaddr_in6,
        flags: libc::c_int,
        storage: [u64; 34],
    }
    #[repr(C)]
    struct Request {
        name: [libc::c_char; 16],
        value: Value,
    }
    if name.len() >= 16 || name.as_bytes().contains(&0) {
        return None;
    }
    let mut request = Request {
        name: [0; 16],
        value: Value { storage: [0; 34] },
    };
    for (to, from) in request.name.iter_mut().zip(name.bytes()) {
        *to = from as libc::c_char;
    }
    request.value.address = libc::sockaddr_in6 {
        sin6_len: std::mem::size_of::<libc::sockaddr_in6>() as u8,
        sin6_family: libc::AF_INET6 as u8,
        sin6_port: 0,
        sin6_flowinfo: 0,
        sin6_addr: libc::in6_addr {
            s6_addr: address.octets(),
        },
        sin6_scope_id: 0,
    };
    // SIOCGIFAFLAG_IN6 = _IOWR('i',73,struct in6_ifreq), verified against the SDK.
    // SAFETY: request has Darwin's exact size/alignment and initialized storage.
    if unsafe { libc::ioctl(fd.as_raw_fd(), 0xc1206949 as libc::c_ulong, &mut request) } < 0 {
        return None;
    }
    // SAFETY: this ioctl writes the union's flags member on success.
    let flags = unsafe { request.value.flags };
    Some((flags & 0x10 != 0, flags & (0x02 | 0x04 | 0x08) != 0))
}

#[cfg(test)]
mod flags_tests {
    use super::*;

    #[test]
    fn if_inet6_rows_map_by_interface_and_address() {
        let text = "\
00000000000000000000000000000001 01 80 10 80       lo
20010db8000000000000000000000001 02 40 00 20     eth0
20010db8000000000000000000000002 02 40 00 40     eth0
20010db8000000000000000000000002 03 40 00 00     eth1
fe800000000000000000000000000001 02 40 20 08     eth0
malformed line
";
        let table = parse_if_inet6(text);
        let flags = |name: &str, address: &str| {
            let address: std::net::Ipv6Addr = address.parse().unwrap();
            table.get(&(name.to_owned(), u128::from(address))).copied()
        };
        assert_eq!(flags("lo", "::1"), Some((false, false)));
        assert_eq!(flags("eth0", "2001:db8::1"), Some((true, false)));
        assert_eq!(flags("eth0", "2001:db8::2"), Some((false, true)));
        assert_eq!(flags("eth1", "2001:db8::2"), Some((false, false)));
        assert_eq!(flags("eth0", "fe80::1"), Some((false, true)));
        assert_eq!(flags("eth1", "2001:db8::1"), None);
        assert_eq!(table.len(), 5);
    }

    #[test]
    fn host_reported_flags_map_by_interface_and_address() {
        let flag = |interface: &str, address: &str, deprecated, tentative| HostAddressFlags {
            interface: interface.into(),
            address: address.parse().unwrap(),
            deprecated,
            tentative,
        };
        let table = host_flag_table(&[
            flag("wlan0", "2001:db8::1", true, false),
            flag("wlan0", "2001:db8::2", false, true),
            flag("wlan0", "2001:db8::1", false, false),
            flag("rmnet0", "2001:db8::1", false, false),
        ]);
        let flags = |name: &str, address: &str| {
            let address: std::net::Ipv6Addr = address.parse().unwrap();
            table.get(&(name.to_owned(), u128::from(address))).copied()
        };
        assert_eq!(flags("wlan0", "2001:db8::1"), Some((true, false)));
        assert_eq!(flags("wlan0", "2001:db8::2"), Some((false, true)));
        assert_eq!(flags("rmnet0", "2001:db8::1"), Some((false, false)));
        assert_eq!(flags("rmnet0", "2001:db8::2"), None);
        assert_eq!(table.len(), 3);
    }

    #[test]
    fn batch_flags_match_the_one_address_answer_in_order() {
        let mut pairs: Vec<(String, IpAddr)> = if_addrs::get_if_addrs()
            .unwrap()
            .into_iter()
            .map(|iface| (iface.name.clone(), iface.ip()))
            .collect();
        // An address no interface carries fails closed as tentative, and an
        // IPv4 address has no duplicate-address state at all.
        pairs.push(("weaver-none0".into(), "2001:db8::7".parse().unwrap()));
        pairs.push(("weaver-none0".into(), "192.0.2.7".parse().unwrap()));
        let borrowed: Vec<(&str, IpAddr)> = pairs
            .iter()
            .map(|(name, address)| (name.as_str(), *address))
            .collect();
        let batch = address_flags_many(&borrowed);
        let one_by_one: Vec<_> = borrowed
            .iter()
            .map(|&(name, address)| address_flags(name, address))
            .collect();
        assert_eq!(batch, one_by_one);
        assert_eq!(batch[batch.len() - 2], (false, true));
        assert_eq!(batch[batch.len() - 1], (false, false));
    }

    #[test]
    fn an_all_ipv4_batch_reads_no_platform_state() {
        let addresses = [
            ("eth0", "192.0.2.1".parse().unwrap()),
            ("eth1", "198.51.100.1".parse().unwrap()),
        ];
        assert_eq!(address_flags_many(&addresses), vec![(false, false); 2]);
    }
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "windows"
)))]
fn native_address_flags(_name: &str, _address: IpAddr) -> Option<(bool, bool)> {
    None
}

#[cfg(target_os = "windows")]
fn native_address_flags(name: &str, address: IpAddr) -> Option<(bool, bool)> {
    use windows_sys::Win32::{
        NetworkManagement::IpHelper::{
            FreeMibTable, GetUnicastIpAddressTable, MIB_UNICASTIPADDRESS_TABLE,
        },
        Networking::WinSock::AF_INET6,
    };
    let IpAddr::V6(address) = address else {
        return Some((false, false));
    };
    let index = if_addrs::get_if_addrs()
        .ok()?
        .into_iter()
        .find(|interface| interface.name == name)?
        .index?;
    let mut table: *mut MIB_UNICASTIPADDRESS_TABLE = std::ptr::null_mut();
    // SAFETY: API initializes the output table, freed exactly once below.
    if unsafe { GetUnicastIpAddressTable(AF_INET6, &mut table) } != 0 || table.is_null() {
        return None;
    }
    // SAFETY: Windows allocates NumEntries contiguous rows following the header.
    let rows = unsafe {
        std::slice::from_raw_parts((*table).Table.as_ptr(), (*table).NumEntries as usize)
    };
    let result = rows.iter().find_map(|row| {
        // SAFETY: the AF_INET6 query produces IPv6 sockaddr rows.
        let bytes = unsafe { row.Address.Ipv6.sin6_addr.u.Byte };
        if row.InterfaceIndex != index || bytes != address.octets() {
            return None;
        }
        Some((
            row.DadState == 3 || row.PreferredLifetime == 0,
            row.DadState < 3 || row.SkipAsSource != 0,
        ))
    });
    // SAFETY: table came from GetUnicastIpAddressTable and has not been freed.
    unsafe { FreeMibTable(table.cast()) };
    result
}
