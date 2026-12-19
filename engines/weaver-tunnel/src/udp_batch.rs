// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bounded datagram batches on already routed sockets. The caller owns
//! readiness, route checks and the single-packet fallback on other hosts.

#[cfg(any(target_os = "linux", target_os = "android"))]
use std::{io, net::SocketAddr, os::fd::AsRawFd};

/// Maximum receive batch size.
pub const RECV_MANY_DATAGRAMS: usize = 64;
/// Maximum send batch size.
pub const SEND_MANY_DATAGRAMS: usize = 32;

/// Whether one system call receives several datagrams, and sends several
/// to several addresses, on this host: Linux (recvmmsg and sendmmsg).
pub const TAKES_MANY: bool = cfg!(any(target_os = "linux", target_os = "android"));

/// Receive into independent heads with one shared overflow buffer. Only
/// the last datagram to overflow its head can retain its tail. Each slot
/// reports the sender if known and the length only for a whole packet.
/// Call inside the socket's readable try_io.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn receive_with_spill<'a>(
    socket: &tokio::net::UdpSocket,
    into: impl Iterator<Item = &'a mut [u8]>,
    spill: &mut [u8],
    received: &mut [Option<(Option<usize>, SocketAddr)>; RECV_MANY_DATAGRAMS],
) -> io::Result<usize> {
    many::recv(socket.as_raw_fd(), into, spill, received)
}

/// Sends datagrams that lie end to end in `bytes` in one system call:
/// `parts` gives each one's length and address, at most
/// [`SEND_MANY_DATAGRAMS`] of them are sent. How many went, counted from
/// the first; it fails when the first could not be sent.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn send_many(
    socket: &tokio::net::UdpSocket,
    bytes: &[u8],
    parts: &[(usize, SocketAddr)],
) -> io::Result<usize> {
    let mut remaining = bytes;
    many::send(
        socket.as_raw_fd(),
        parts.iter().map(|&(len, target)| {
            let (packet, rest) = remaining
                .split_at_checked(len)
                .ok_or(io::ErrorKind::InvalidInput)?;
            remaining = rest;
            Ok((packet, target))
        }),
    )
}

/// Send independent payload slices in one call on an already bound socket.
/// The result counts the prefix sent. Call inside the socket's writable try_io.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn send_datagrams<'a>(
    socket: &tokio::net::UdpSocket,
    packets: impl Iterator<Item = (&'a [u8], SocketAddr)>,
) -> io::Result<usize> {
    many::send(socket.as_raw_fd(), packets.map(Ok))
}

/// Read into independent buffers in one call on an already bound socket.
/// A truncated packet or unknown sender has no metadata. Call inside the
/// socket's readable try_io.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn receive_datagrams(
    socket: &tokio::net::UdpSocket,
    into: &mut [&mut [u8]],
    received: &mut [Option<(usize, SocketAddr)>],
) -> io::Result<usize> {
    let mut metadata = [None; RECV_MANY_DATAGRAMS];
    let got = receive_with_spill(
        socket,
        into.iter_mut()
            .take(received.len())
            .map(|buffer| &mut **buffer),
        &mut [],
        &mut metadata,
    )?;
    for (out, packet) in received.iter_mut().zip(&metadata[..got]) {
        *out = packet.and_then(|(len, from)| len.map(|len| (len, from)));
    }
    Ok(got)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod many {
    use std::{
        io, mem,
        net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
        os::fd::RawFd,
    };

    use super::{RECV_MANY_DATAGRAMS, SEND_MANY_DATAGRAMS};

    // An address of either family fits the IPv6 one's room.
    type Name = libc::sockaddr_in6;

    // The host's address families and address lengths in the C types the
    // host takes, each checked to fit when this builds.
    const INET: libc::sa_family_t = family(libc::AF_INET);
    const INET6: libc::sa_family_t = family(libc::AF_INET6);
    const V4_LEN: libc::socklen_t = length(mem::size_of::<libc::sockaddr_in>());
    const NAME_LEN: libc::socklen_t = length(mem::size_of::<Name>());

    const fn family(family: libc::c_int) -> libc::sa_family_t {
        let [low, high, rest @ ..] = family.to_le_bytes();
        assert!(matches!(rest, [0, 0]), "an address family fits sa_family_t");
        libc::sa_family_t::from_le_bytes([low, high])
    }

    const fn length(size: usize) -> libc::socklen_t {
        let bytes = size.to_le_bytes();
        let mut at = 4;
        while at < bytes.len() {
            assert!(bytes[at] == 0, "an address length fits socklen_t");
            at += 1;
        }
        libc::socklen_t::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    // Writes `addr` as the host names it; its length.
    fn name(addr: SocketAddr, out: &mut Name) -> libc::socklen_t {
        match addr {
            SocketAddr::V4(v4) => {
                let named = libc::sockaddr_in {
                    sin_family: INET,
                    sin_port: v4.port().to_be(),
                    sin_addr: libc::in_addr {
                        s_addr: u32::from_ne_bytes(v4.ip().octets()),
                    },
                    sin_zero: [0; 8],
                };
                // SAFETY: `out` is valid for writes of an IPv6 address,
                // which is larger than an IPv4 one and aligned at least as
                // strictly.
                unsafe {
                    std::ptr::from_mut(out)
                        .cast::<libc::sockaddr_in>()
                        .write(named)
                };
                V4_LEN
            }
            SocketAddr::V6(v6) => {
                *out = libc::sockaddr_in6 {
                    sin6_family: INET6,
                    sin6_port: v6.port().to_be(),
                    sin6_flowinfo: v6.flowinfo(),
                    sin6_addr: libc::in6_addr {
                        s6_addr: v6.ip().octets(),
                    },
                    sin6_scope_id: v6.scope_id(),
                };
                NAME_LEN
            }
        }
    }

    // The address the host wrote, when it is an IP one.
    fn named(name: &Name) -> Option<SocketAddr> {
        match libc::c_int::from(name.sin6_family) {
            libc::AF_INET => {
                // SAFETY: the host wrote an IPv4 address, which is smaller
                // than `name` and aligned no more strictly; any bytes are a
                // valid one.
                let v4 = unsafe { std::ptr::from_ref(name).cast::<libc::sockaddr_in>().read() };
                Some(SocketAddr::V4(SocketAddrV4::new(
                    Ipv4Addr::from(v4.sin_addr.s_addr.to_ne_bytes()),
                    u16::from_be(v4.sin_port),
                )))
            }
            libc::AF_INET6 => Some(SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::from(name.sin6_addr.s6_addr),
                u16::from_be(name.sin6_port),
                name.sin6_flowinfo,
                name.sin6_scope_id,
            ))),
            _ => None,
        }
    }

    pub(super) fn recv<'a>(
        fd: RawFd,
        into: impl Iterator<Item = &'a mut [u8]>,
        spill: &mut [u8],
        received: &mut [Option<(Option<usize>, SocketAddr)>; RECV_MANY_DATAGRAMS],
    ) -> io::Result<usize> {
        let mut most = 0;
        // SAFETY: message headers, buffer descriptions and addresses are
        // plain data for which all zeroes is a valid value.
        let mut names: [Name; RECV_MANY_DATAGRAMS] = unsafe { mem::zeroed() };
        let mut bufs: [[libc::iovec; 2]; RECV_MANY_DATAGRAMS] = unsafe { mem::zeroed() };
        let mut msgs: [libc::mmsghdr; RECV_MANY_DATAGRAMS] = unsafe { mem::zeroed() };
        let spill_at = spill.as_mut_ptr();
        for (i, head) in into.take(RECV_MANY_DATAGRAMS).enumerate() {
            most += 1;
            bufs[i] = [
                libc::iovec {
                    iov_base: head.as_mut_ptr().cast(),
                    iov_len: head.len(),
                },
                // Every datagram's second buffer is the one `spill`: the
                // host fills the datagrams in order, so a long one's rest
                // stays there unless a later long one follows it.
                libc::iovec {
                    iov_base: spill_at.cast(),
                    iov_len: spill.len().saturating_sub(head.len()),
                },
            ];
            let msg = &mut msgs[i].msg_hdr;
            msg.msg_name = (&raw mut names[i]).cast();
            msg.msg_namelen = NAME_LEN;
            msg.msg_iov = bufs[i].as_mut_ptr();
            msg.msg_iovlen = 2;
        }
        let count = batch(most)?;
        // SAFETY: the first `most` headers each name an address and two
        // buffers that are valid for writes of the lengths given and
        // outlive the call: the arrays above, the entries' buffers, which
        // `into` borrows exclusively, and `spill`, borrowed exclusively
        // and named by every header, which the host only writes bytes to.
        // `fd` is an open socket for the call, which does not wait.
        let got = unsafe {
            libc::recvmmsg(
                fd,
                msgs.as_mut_ptr(),
                count,
                libc::MSG_DONTWAIT as _,
                std::ptr::null_mut(),
            )
        };
        let Ok(got) = usize::try_from(got) else {
            return Err(io::Error::last_os_error());
        };
        // The rest of a long datagram is whole only for the last long one.
        let mut long_after = false;
        for (i, entry) in received[..got].iter_mut().enumerate().rev() {
            let cut = msgs[i].msg_hdr.msg_flags & libc::MSG_TRUNC != 0;
            let len = usize::try_from(msgs[i].msg_len).ok();
            let long = len.is_none_or(|len| len > bufs[i][0].iov_len);
            let whole = !cut && !(long && long_after);
            *entry = named(&names[i]).map(|from| (len.filter(|_| whole), from));
            long_after |= long;
        }
        Ok(got)
    }

    pub(super) fn send<'a>(
        fd: RawFd,
        packets: impl Iterator<Item = io::Result<(&'a [u8], SocketAddr)>>,
    ) -> io::Result<usize> {
        let mut most = 0;
        // SAFETY: message headers, buffer descriptions and addresses are
        // plain data for which all zeroes is a valid value.
        let mut names: [Name; SEND_MANY_DATAGRAMS] = unsafe { mem::zeroed() };
        let mut bufs: [libc::iovec; SEND_MANY_DATAGRAMS] = unsafe { mem::zeroed() };
        let mut msgs: [libc::mmsghdr; SEND_MANY_DATAGRAMS] = unsafe { mem::zeroed() };
        for (i, packet) in packets.take(SEND_MANY_DATAGRAMS).enumerate() {
            let (datagram, target) = packet?;
            most += 1;
            bufs[i] = libc::iovec {
                iov_base: datagram.as_ptr().cast_mut().cast(),
                iov_len: datagram.len(),
            };
            let msg = &mut msgs[i].msg_hdr;
            msg.msg_namelen = name(target, &mut names[i]);
            msg.msg_name = (&raw mut names[i]).cast();
            msg.msg_iov = &raw mut bufs[i];
            msg.msg_iovlen = 1;
        }
        let count = batch(most)?;
        // SAFETY: the first `most` headers each name an address and one
        // borrowed buffer, all of which outlive the call, which only
        // reads them. `fd` is an open socket for the call.
        let sent = unsafe { libc::sendmmsg(fd, msgs.as_mut_ptr(), count, 0) };
        usize::try_from(sent).map_err(|_| io::Error::last_os_error())
    }

    // The count of headers filled, as the host takes it; none is refused.
    fn batch(most: usize) -> io::Result<libc::c_uint> {
        match libc::c_uint::try_from(most) {
            Ok(0) | Err(_) => Err(io::ErrorKind::InvalidInput.into()),
            Ok(count) => Ok(count),
        }
    }
}
