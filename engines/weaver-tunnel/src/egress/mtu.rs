// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Local link evidence only. No probe destinations or host address
//! publication. On System the kernel picks the interface by its routing
//! table, so a family's limit is the MTU of the interface its default
//! route leaves through, read from that table without sending a packet.
use super::{SocketEgress, usable_address};
use std::{collections::HashMap, io, net::IpAddr};

/// The interface that limits one family's datagrams, and its MTU.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkMtu {
    pub interface: String,
    pub mtu: u16,
}

impl SocketEgress {
    /// Per-family (IPv4 then IPv6) upper bounds on a datagram's IP size.
    /// May read interface metadata and must run on a blocking thread.
    pub fn link_mtu(&self) -> io::Result<[Option<u16>; 2]> {
        Ok(self.links()?.map(|link| link.map(|link| link.mtu)))
    }

    /// Per-family (IPv4 then IPv6) limiting interface and its MTU. None on
    /// a family when no eligible interface has evidence. On System, the
    /// interface of the family's default route; where the routing table
    /// cannot be read, the smallest MTU over every eligible interface,
    /// unknown if any of them has no evidence.
    /// May read interface metadata and must run on a blocking thread.
    pub fn links(&self) -> io::Result<[Option<LinkMtu>; 2]> {
        let interfaces = if_addrs::get_if_addrs()?;
        let mut mtus = HashMap::new();
        #[cfg(target_os = "macos")]
        let native = darwin_mtus()?;
        for iface in &interfaces {
            let name = iface.name.as_str();
            if mtus.contains_key(name) {
                continue;
            }
            #[cfg(target_os = "macos")]
            let mtu = native.get(name).copied();
            #[cfg(any(target_os = "linux", target_os = "android"))]
            let mtu = sysfs_mtu(name);
            #[cfg(windows)]
            let mtu = iface.index.and_then(windows_mtu);
            #[cfg(not(any(
                target_os = "linux",
                target_os = "android",
                target_os = "macos",
                windows
            )))]
            let mtu = None::<u32>;
            mtus.insert(name, mtu);
        }
        let defaults = match self {
            SocketEgress::System => default_routes(&interfaces),
            _ => [None, None],
        };
        Ok(limits(
            self,
            &defaults,
            interfaces.iter().filter(|i| i.is_oper_up()).map(|i| {
                let name = i.name.as_str();
                (name, i.ip(), mtus.get(name).copied().flatten())
            }),
        ))
    }
}

fn limits<'a>(
    binding: &SocketEgress,
    defaults: &[Option<String>; 2],
    rows: impl Iterator<Item = (&'a str, IpAddr, Option<u32>)>,
) -> [Option<LinkMtu>; 2] {
    let mut result: [Option<(&str, u16)>; 2] = [None; 2];
    for (name, address, mtu) in rows {
        let family = usize::from(address.is_ipv6());
        if !usable_address(address)
            || address.is_loopback()
            || !match binding {
                SocketEgress::System => defaults[family].as_deref().is_none_or(|d| d == name),
                SocketEgress::SourceAddress(source) => *source == address,
                SocketEgress::Interface(device) => device == name,
            }
        {
            continue;
        }
        let n = mtu.unwrap_or(0).min(u16::MAX.into()) as u16;
        let slot = &mut result[family];
        if slot.is_none_or(|(_, held)| n < held) {
            *slot = Some((name, n));
        }
    }
    result.map(|link| {
        link.filter(|&(_, mtu)| mtu != 0)
            .map(|(name, mtu)| LinkMtu {
                interface: name.to_owned(),
                mtu,
            })
    })
}

/// The interface of each family's default route (IPv4 then IPv6). None
/// where the table has no default route or cannot be read.
fn default_routes(interfaces: &[if_addrs::Interface]) -> [Option<String>; 2] {
    // Only macOS and Windows name a route's interface by index.
    #[cfg(not(any(target_os = "macos", windows)))]
    let _ = interfaces;
    #[cfg(any(target_os = "macos", windows))]
    let named = |index: u32| {
        interfaces
            .iter()
            .find(|i| i.index == Some(index))
            .map(|i| i.name.clone())
    };
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let read = |path| std::fs::read_to_string(path).ok();
        [
            read("/proc/net/route").and_then(|t| linux_default_v4(&t)),
            read("/proc/net/ipv6_route").and_then(|t| linux_default_v6(&t)),
        ]
    }
    #[cfg(target_os = "macos")]
    {
        [libc::AF_INET, libc::AF_INET6].map(|family| {
            darwin_routes(family)
                .and_then(|t| darwin_default(&t, family))
                .and_then(|i| named(u32::from(i)))
        })
    }
    #[cfg(windows)]
    {
        windows_defaults().map(|index| index.and_then(named))
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        windows
    )))]
    {
        [None, None]
    }
}

/// /proc/net/route: the up route to 0.0.0.0/0 with the lowest metric.
#[cfg(any(target_os = "linux", target_os = "android", test))]
fn linux_default_v4(table: &str) -> Option<String> {
    const UP: u32 = 0x1;
    const REJECT: u32 = 0x200;
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            let f: Vec<&str> = line.split_whitespace().collect();
            let flags = u32::from_str_radix(f.get(3)?, 16).ok()?;
            let metric: u32 = f.get(6)?.parse().ok()?;
            (*f.get(1)? == "00000000"
                && *f.get(7)? == "00000000"
                && flags & UP != 0
                && flags & REJECT == 0
                && f[0] != "lo")
                .then(|| (metric, f[0].to_owned()))
        })
        .min_by_key(|(metric, _)| *metric)
        .map(|(_, name)| name)
}

/// /proc/net/ipv6_route: the up route to ::/0 with the lowest metric.
#[cfg(any(target_os = "linux", target_os = "android", test))]
fn linux_default_v6(table: &str) -> Option<String> {
    const UP: u32 = 0x1;
    const REJECT: u32 = 0x200;
    table
        .lines()
        .filter_map(|line| {
            let f: Vec<&str> = line.split_whitespace().collect();
            let metric = u32::from_str_radix(f.get(5)?, 16).ok()?;
            let flags = u32::from_str_radix(f.get(8)?, 16).ok()?;
            (f[0].bytes().all(|b| b == b'0')
                && f[0].len() == 32
                && *f.get(1)? == "00"
                && flags & UP != 0
                && flags & REJECT == 0
                && *f.get(9)? != "lo")
                .then(|| (metric, f[9].to_owned()))
        })
        .min_by_key(|(metric, _)| *metric)
        .map(|(_, name)| name)
}

/// The kernel's gateway routes for one family, as routing messages.
#[cfg(target_os = "macos")]
fn darwin_routes(family: i32) -> Option<Vec<u8>> {
    let mut mib = [
        libc::CTL_NET,
        libc::PF_ROUTE,
        0,
        family,
        libc::NET_RT_FLAGS,
        libc::RTF_GATEWAY,
    ];
    let mut len = 0usize;
    // SAFETY: a null buffer asks only for the size the dump needs.
    if unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as u32,
            std::ptr::null_mut(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    } != 0
    {
        return None;
    }
    // The table may grow between the two calls.
    len += len / 2 + 1024;
    let mut buf = vec![0u8; len];
    // SAFETY: buf is writable for len bytes; the kernel writes at most len
    // and stores the length it wrote.
    if unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as u32,
            buf.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    } != 0
    {
        return None;
    }
    buf.truncate(len);
    Some(buf)
}

/// The interface index of the first up, unscoped default route in a
/// routing message dump.
#[cfg(target_os = "macos")]
fn darwin_default(dump: &[u8], family: i32) -> Option<u16> {
    const HEADER: usize = size_of::<libc::rt_msghdr>();
    let (addr_at, addr_len) = match family {
        libc::AF_INET => (4, 4),
        _ => (8, 16),
    };
    let mut rest = dump;
    while rest.len() >= HEADER {
        let length = usize::from(u16::from_ne_bytes([rest[0], rest[1]]));
        if length < HEADER || length > rest.len() {
            return None;
        }
        let (message, next) = rest.split_at(length);
        rest = next;
        // SAFETY: message holds at least one whole header; the read is
        // unaligned because the dump is a byte buffer.
        let header = unsafe { message.as_ptr().cast::<libc::rt_msghdr>().read_unaligned() };
        if header.rtm_flags & libc::RTF_UP == 0 || header.rtm_flags & libc::RTF_IFSCOPE != 0 {
            continue;
        }
        let mut addrs = &message[HEADER..];
        let mut dst = None;
        let mut mask: Option<&[u8]> = None;
        for bit in 0..8 {
            if header.rtm_addrs & (1 << bit) == 0 {
                continue;
            }
            let len = usize::from(*addrs.first()?);
            // Socket addresses are padded to four bytes; an empty one
            // still takes four.
            let step = if len == 0 { 4 } else { (len + 3) & !3 };
            let sa = addrs.get(..len.max(2))?;
            match 1 << bit {
                libc::RTA_DST => dst = Some(sa),
                libc::RTA_NETMASK => mask = Some(sa),
                _ => {}
            }
            addrs = addrs.get(step..).unwrap_or_default();
        }
        let Some(dst) = dst else { continue };
        let unspecified = i32::from(dst[1]) == family
            && dst
                .get(addr_at..addr_at + addr_len)
                .is_some_and(|a| a.iter().all(|&b| b == 0));
        let whole = mask.is_none_or(|m| m.iter().skip(2).all(|&b| b == 0));
        if unspecified && whole {
            return Some(header.rtm_index);
        }
    }
    None
}

/// The interface of each family's default route with the lowest route
/// plus interface metric, as the stack orders them.
#[cfg(windows)]
fn windows_defaults() -> [Option<u32>; 2] {
    use windows_sys::Win32::{
        NetworkManagement::IpHelper::{
            FreeMibTable, GetIpForwardTable2, GetIpInterfaceEntry, MIB_IPFORWARD_TABLE2,
            MIB_IPINTERFACE_ROW,
        },
        Networking::WinSock::{AF_INET, AF_INET6, AF_UNSPEC},
    };
    let mut table: *mut MIB_IPFORWARD_TABLE2 = std::ptr::null_mut();
    // SAFETY: table is a writable pointer; a successful call allocates a
    // table that FreeMibTable releases below.
    if unsafe { GetIpForwardTable2(AF_UNSPEC, &mut table) } != 0 || table.is_null() {
        return [None, None];
    }
    let mut best = [None::<(u64, u32)>; 2];
    // SAFETY: the table holds NumEntries rows laid out after its count.
    let rows = unsafe {
        std::slice::from_raw_parts((*table).Table.as_ptr(), (*table).NumEntries as usize)
    };
    for row in rows {
        // SAFETY: si_family is valid for every SOCKADDR_INET variant.
        let family = unsafe { row.DestinationPrefix.Prefix.si_family };
        let slot = match family {
            AF_INET => 0,
            AF_INET6 => 1,
            _ => continue,
        };
        if row.DestinationPrefix.PrefixLength != 0 || row.Loopback != 0 {
            continue;
        }
        let mut entry = MIB_IPINTERFACE_ROW {
            Family: family,
            InterfaceIndex: row.InterfaceIndex,
            ..Default::default()
        };
        // SAFETY: the row names the interface by family and index and
        // stays writable for the synchronous call.
        if unsafe { GetIpInterfaceEntry(&mut entry) } != 0 || entry.Connected == 0 {
            continue;
        }
        let metric = u64::from(row.Metric) + u64::from(entry.Metric);
        if best[slot].is_none_or(|(held, _)| metric < held) {
            best[slot] = Some((metric, row.InterfaceIndex));
        }
    }
    // SAFETY: table came from GetIpForwardTable2 and is freed once.
    unsafe { FreeMibTable(table.cast()) };
    best.map(|b| b.map(|(_, index)| index))
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn sysfs_mtu(name: &str) -> Option<u32> {
    if name.is_empty() || matches!(name, "." | "..") || name.contains('/') {
        return None;
    }
    let path = std::path::Path::new("/sys/class/net")
        .join(name)
        .join("mtu");
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

#[cfg(windows)]
fn windows_mtu(index: u32) -> Option<u32> {
    use windows_sys::Win32::NetworkManagement::IpHelper::{GetIfEntry2, MIB_IF_ROW2};
    let mut row = MIB_IF_ROW2 {
        InterfaceIndex: index,
        ..Default::default()
    };
    // SAFETY: the zero-initialized row names the interface by its index,
    // and remains writable for the duration of the synchronous call.
    (unsafe { GetIfEntry2(&mut row) } == 0).then_some(row.Mtu)
}

#[cfg(target_os = "macos")]
fn darwin_mtus() -> io::Result<HashMap<String, u32>> {
    use std::{ffi::CStr, ptr};
    struct List(*mut libc::ifaddrs);
    impl Drop for List {
        fn drop(&mut self) {
            // SAFETY: this is the original list returned by getifaddrs.
            unsafe { libc::freeifaddrs(self.0) }
        }
    }
    let mut first = ptr::null_mut();
    // SAFETY: first is a writable list pointer. Successful non-null
    // results are freed once by List, including on an early return.
    if unsafe { libc::getifaddrs(&mut first) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut mtus = HashMap::new();
    if first.is_null() {
        return Ok(mtus);
    }
    let list = List(first);
    let mut next = list.0;
    while !next.is_null() {
        // SAFETY: next follows links in the owned list. Darwin AF_LINK
        // entries carry struct if_data and NUL-terminated interface names.
        unsafe {
            let row = &*next;
            next = row.ifa_next;
            if row.ifa_addr.is_null()
                || row.ifa_data.is_null()
                || row.ifa_name.is_null()
                || i32::from((*row.ifa_addr).sa_family) != libc::AF_LINK
            {
                continue;
            }
            if let Ok(name) = CStr::from_ptr(row.ifa_name).to_str() {
                let data = row.ifa_data.cast::<libc::if_data>();
                let mtu = ptr::addr_of!((*data).ifi_mtu).read_unaligned();
                mtus.insert(name.to_owned(), mtu);
            }
        }
    }
    Ok(mtus)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn links(
        binding: &SocketEgress,
        defaults: [Option<&str>; 2],
        rows: &[(&str, IpAddr, Option<u32>)],
    ) -> [Option<(String, u16)>; 2] {
        limits(
            binding,
            &defaults.map(|d| d.map(str::to_owned)),
            rows.iter().copied(),
        )
        .map(|link| link.map(|l| (l.interface, l.mtu)))
    }

    #[test]
    fn family_and_saved_binding_determine_limiting_interface() {
        let source = IpAddr::from([10, 1, 2, 3]);
        let rows = [
            ("a", source, Some(1450)),
            ("b", [10, 4, 5, 6].into(), Some(1300)),
            ("a", "2001:db8::1".parse().unwrap(), Some(1480)),
            ("c", [127, 0, 0, 1].into(), None),
        ];
        let unknown = ("d", IpAddr::from([10, 7, 8, 9]), None);
        let with_unknown: Vec<_> = rows.iter().copied().chain([unknown]).collect();
        let link = |name: &str, mtu| Some((name.to_owned(), mtu));
        // Without a readable routing table, every eligible interface bounds it.
        assert_eq!(
            links(&SocketEgress::System, [None, None], &rows),
            [link("b", 1300), link("a", 1480)]
        );
        assert_eq!(
            links(&SocketEgress::System, [None, None], &with_unknown),
            [None, link("a", 1480)]
        );
        // The default route's interface alone sets the limit: a smaller or
        // unreadable interface elsewhere does not lower it.
        assert_eq!(
            links(&SocketEgress::System, [Some("a"), Some("a")], &with_unknown),
            [link("a", 1450), link("a", 1480)]
        );
        // A default route through an interface with no evidence is unknown.
        assert_eq!(
            links(&SocketEgress::System, [Some("d"), None], &with_unknown),
            [None, link("a", 1480)]
        );
        assert_eq!(
            links(
                &SocketEgress::Interface("a".into()),
                [Some("b"), None],
                &rows
            ),
            [link("a", 1450), link("a", 1480)]
        );
        assert_eq!(
            links(
                &SocketEgress::SourceAddress(source),
                [Some("b"), None],
                &rows
            ),
            [link("a", 1450), None]
        );
    }

    #[test]
    fn linux_routing_tables_name_the_lowest_metric_default_interface() {
        let v4 = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n\
wg0\t00000000\t00000000\t0001\t0\t0\t50\t00000080\t0\t0\t0\n\
eth1\t00000000\t0101A8C0\t0003\t0\t0\t200\t00000000\t0\t0\t0\n\
eth0\t00000000\t0100000A\t0003\t0\t0\t100\t00000000\t0\t0\t0\n\
eth2\t00000000\t0100000A\t0202\t0\t0\t1\t00000000\t0\t0\t0\n\
eth0\t0000000A\t00000000\t0001\t0\t0\t0\t00FFFFFF\t0\t0\t0\n";
        assert_eq!(linux_default_v4(v4).as_deref(), Some("eth0"));
        assert_eq!(linux_default_v4("Iface\tDestination\n"), None);
        let zero = "00000000000000000000000000000000";
        let v6 = format!(
            "{zero} 00 {zero} 00 {zero} 00000400 00000001 00000000 00000003 eth1\n\
{zero} 00 {zero} 00 {zero} 00000100 00000001 00000000 00000003 eth0\n\
{zero} 00 {zero} 00 {zero} ffffffff 00000001 00000000 00200200 lo\n\
fe800000000000000000000000000000 40 {zero} 00 {zero} 00000100 00000001 00000000 00000001 eth2\n"
        );
        assert_eq!(linux_default_v6(&v6).as_deref(), Some("eth0"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn darwin_route_dump_names_the_unscoped_default_route() {
        // A routing message: header, then the destination, gateway and
        // netmask addresses its flags announce, each padded to four bytes.
        fn message(index: u16, flags: i32, dst: [u8; 4], mask: Option<[u8; 4]>) -> Vec<u8> {
            let header = size_of::<libc::rt_msghdr>();
            let sin = |a: [u8; 4]| {
                let mut s = vec![16, libc::AF_INET as u8, 0, 0];
                s.extend_from_slice(&a);
                s.resize(16, 0);
                s
            };
            let mut body = sin(dst);
            body.extend(sin([192, 168, 1, 1]));
            let mut addrs = libc::RTA_DST | libc::RTA_GATEWAY;
            if let Some(mask) = mask {
                addrs |= libc::RTA_NETMASK;
                // A netmask is often truncated after its last nonzero byte.
                let used = 4 + mask.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                let mut m = vec![used as u8, libc::AF_INET as u8, 0, 0];
                m.extend_from_slice(&mask[..used - 4]);
                m.resize((used + 3) & !3, 0);
                if used == 4 {
                    m = vec![0, 0, 0, 0];
                }
                body.extend(m);
            }
            let mut out = vec![0u8; header];
            // SAFETY: out holds one zeroed header written unaligned.
            unsafe {
                let mut h: libc::rt_msghdr = std::mem::zeroed();
                h.rtm_msglen = (header + body.len()) as u16;
                h.rtm_index = index;
                h.rtm_flags = flags;
                h.rtm_addrs = addrs;
                out.as_mut_ptr()
                    .cast::<libc::rt_msghdr>()
                    .write_unaligned(h);
            }
            out.extend(body);
            out
        }
        let up = libc::RTF_UP | libc::RTF_GATEWAY;
        let mut dump = message(9, up, [10, 0, 0, 0], Some([255, 0, 0, 0]));
        dump.extend(message(7, up | libc::RTF_IFSCOPE, [0; 4], Some([0; 4])));
        dump.extend(message(5, libc::RTF_GATEWAY, [0; 4], None));
        dump.extend(message(4, up, [0; 4], Some([0; 4])));
        dump.extend(message(3, up, [0; 4], None));
        assert_eq!(darwin_default(&dump, libc::AF_INET), Some(4));
        assert_eq!(
            darwin_default(&dump[..dump.len() - 1], libc::AF_INET),
            Some(4)
        );
        assert_eq!(
            darwin_default(
                &message(9, up, [10, 0, 0, 0], Some([255, 0, 0, 0])),
                libc::AF_INET
            ),
            None
        );
    }
}
