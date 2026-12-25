// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Local link evidence only. No probe destinations or host address
//! publication. On System the kernel picks the interface by its routes and
//! policy rules, so a family's limit is the MTU of the interface that owns
//! the local address the kernel chooses toward a documentation address.
//! Choosing it connects a datagram socket, which sends nothing.
use super::{PUBLIC_PROBE, PUBLIC_PROBE_V6, SocketEgress, usable_address};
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
    /// interface that owns the local address the kernel chooses for the
    /// family, which honours longest-prefix and policy routing; with no
    /// route for the family, the smallest MTU over every eligible
    /// interface, unknown if any of them has no evidence.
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
        let chosen = match self {
            SocketEgress::System => {
                [PUBLIC_PROBE, PUBLIC_PROBE_V6].map(|to| self.source_toward(to).ok())
            }
            _ => [None, None],
        };
        Ok(limits(
            self,
            &chosen,
            interfaces.iter().filter(|i| i.is_oper_up()).map(|i| {
                let name = i.name.as_str();
                (name, i.ip(), mtus.get(name).copied().flatten())
            }),
        ))
    }
}

/// Picks each family's limiting interface from `rows` (interface,
/// address, MTU). On System, `chosen` holds the local address the kernel
/// chose for each family: only the interface that owns it counts, and
/// none does when no row holds it. A family with no chosen address takes
/// the smallest MTU over every eligible row.
fn limits<'a>(
    binding: &SocketEgress,
    chosen: &[Option<IpAddr>; 2],
    rows: impl Iterator<Item = (&'a str, IpAddr, Option<u32>)>,
) -> [Option<LinkMtu>; 2] {
    let mut result: [Option<(&str, u16)>; 2] = [None; 2];
    for (name, address, mtu) in rows {
        let family = usize::from(address.is_ipv6());
        if !usable_address(address)
            || address.is_loopback()
            || !match binding {
                SocketEgress::System => chosen[family].is_none_or(|c| c == address),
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
        chosen: [Option<IpAddr>; 2],
        rows: &[(&str, IpAddr, Option<u32>)],
    ) -> [Option<(String, u16)>; 2] {
        limits(binding, &chosen, rows.iter().copied())
            .map(|link| link.map(|l| (l.interface, l.mtu)))
    }

    #[test]
    fn family_and_saved_binding_determine_limiting_interface() {
        let source = IpAddr::from([10, 1, 2, 3]);
        let v6: IpAddr = "2001:db8::1".parse().unwrap();
        let rows = [
            ("a", source, Some(1450)),
            ("b", [10, 4, 5, 6].into(), Some(1300)),
            ("a", v6, Some(1480)),
            ("c", [127, 0, 0, 1].into(), None),
        ];
        let unknown = ("d", IpAddr::from([10, 7, 8, 9]), None);
        let with_unknown: Vec<_> = rows.iter().copied().chain([unknown]).collect();
        let link = |name: &str, mtu| Some((name.to_owned(), mtu));
        // No route for a family: every eligible interface bounds it.
        assert_eq!(
            links(&SocketEgress::System, [None, None], &rows),
            [link("b", 1300), link("a", 1480)]
        );
        assert_eq!(
            links(&SocketEgress::System, [None, None], &with_unknown),
            [None, link("a", 1480)]
        );
        // The interface owning the chosen address alone sets the limit: a
        // smaller or unreadable interface elsewhere does not lower it.
        assert_eq!(
            links(
                &SocketEgress::System,
                [Some(source), Some(v6)],
                &with_unknown
            ),
            [link("a", 1450), link("a", 1480)]
        );
        // A chosen address on an interface with no evidence is unknown.
        assert_eq!(
            links(
                &SocketEgress::System,
                [Some(unknown.1), None],
                &with_unknown
            ),
            [None, link("a", 1480)]
        );
        // A chosen address no listed interface owns gives no limit.
        assert_eq!(
            links(
                &SocketEgress::System,
                [
                    Some([192, 0, 2, 50].into()),
                    Some("2001:db8::99".parse().unwrap())
                ],
                &rows
            ),
            [None, None]
        );
        assert_eq!(
            links(
                &SocketEgress::Interface("a".into()),
                [Some([10, 4, 5, 6].into()), None],
                &rows
            ),
            [link("a", 1450), link("a", 1480)]
        );
        assert_eq!(
            links(
                &SocketEgress::SourceAddress(source),
                [Some([10, 4, 5, 6].into()), None],
                &rows
            ),
            [link("a", 1450), None]
        );
    }

    #[test]
    fn a_vpn_the_kernel_chooses_sets_the_limit_beside_a_physical_default_route() {
        // wg0 carries 0/1 and 128/1 (or a policy table) while eth0 keeps
        // 0/0 at 1500. The kernel chooses wg0's address for both families.
        let wg4 = IpAddr::from([10, 64, 0, 2]);
        let wg6: IpAddr = "2001:db8:64::2".parse().unwrap();
        let rows = [
            ("eth0", IpAddr::from([192, 168, 1, 20]), Some(1500)),
            ("eth0", "2001:db8:1::20".parse().unwrap(), Some(1500)),
            ("wg0", wg4, Some(1420)),
            ("wg0", wg6, Some(1420)),
        ];
        assert_eq!(
            links(&SocketEgress::System, [Some(wg4), Some(wg6)], &rows),
            [Some(("wg0".into(), 1420)), Some(("wg0".into(), 1420))]
        );
    }
}
