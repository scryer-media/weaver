// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Local link evidence only. No probe destinations or host address
//! publication. The kernel may select any eligible interface on System.
use super::{SocketEgress, usable_address};
use std::{collections::HashMap, io, net::IpAddr};

impl SocketEgress {
    /// Per-family (IPv4 then IPv6) lower bounds on the egress link MTU.
    /// Unknown on a family if any eligible interface has no evidence.
    /// May read interface metadata and must run on a blocking thread.
    pub fn link_mtu(&self) -> io::Result<[Option<u16>; 2]> {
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
        Ok(limits(
            self,
            interfaces.iter().filter(|i| i.is_oper_up()).map(|i| {
                let name = i.name.as_str();
                (name, i.ip(), mtus.get(name).copied().flatten())
            }),
        ))
    }
}

fn limits<'a>(
    binding: &SocketEgress,
    rows: impl Iterator<Item = (&'a str, IpAddr, Option<u32>)>,
) -> [Option<u16>; 2] {
    let mut result = [None::<u16>; 2];
    for (name, address, mtu) in rows {
        if !usable_address(address)
            || address.is_loopback()
            || !match binding {
                SocketEgress::System => true,
                SocketEgress::SourceAddress(source) => *source == address,
                SocketEgress::Interface(device) => device == name,
            }
        {
            continue;
        }
        let slot = &mut result[usize::from(address.is_ipv6())];
        let n = mtu.unwrap_or(0).min(u16::MAX.into()) as u16;
        *slot = Some(slot.unwrap_or(u16::MAX).min(n));
    }
    result.map(|mtu| mtu.filter(|&v| v != 0))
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
        assert_eq!(
            limits(&SocketEgress::System, rows.into_iter()),
            [Some(1300), Some(1480)]
        );
        assert_eq!(
            limits(&SocketEgress::System, rows.into_iter().chain([unknown])),
            [None, Some(1480)]
        );
        assert_eq!(
            limits(&SocketEgress::Interface("a".into()), rows.into_iter()),
            [Some(1450), Some(1480)]
        );
        assert_eq!(
            limits(&SocketEgress::SourceAddress(source), rows.into_iter()),
            [Some(1450), None]
        );
    }
}
