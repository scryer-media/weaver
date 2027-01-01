// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which disk a directory lies on.
//
// A disk is told by its device id, except behind a Docker Desktop share,
// where the device id the container reads is the share's: several Mac disks
// answer one device id, and one Mac disk can answer two. There the disk is
// the Mac's, read from the mount record ([`super::host_share`]).

use std::sync::Arc;

use crate::store::ShareKey;

// One disk, as accounting, write lanes, admission and room waits count it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DiskId {
    // The device id the OS gives the directory.
    Device(u64),
    // A disk of the Mac behind a Docker Desktop share.
    Mac(MacDisk),
    // A share of the network Weaver speaks to itself.
    Share(ShareKey),
}

// A disk of the Mac that Docker Desktop shares a folder from.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MacDisk {
    // The Mac's own disk: every folder not under `/Volumes`.
    Main,
    // A disk mounted at `/Volumes/<name>`.
    Volume(Arc<str>),
}

// Where a directory lies, as one read of it found: its disk, the device id
// the OS gave it (none on a share Weaver speaks to itself), and the mount it lies on where the mount table was read
// (Linux): two mounts of one disk take no rename between them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub disk: DiskId,
    pub device: Option<u64>,
    // The mount id `/proc/self/mountinfo` gives the directory's mount.
    pub mount: Option<u64>,
}

impl Place {
    // A directory on device `device` off any Docker Desktop share: its disk
    // is its device.
    pub fn on_device(device: u64) -> Self {
        Self {
            disk: DiskId::Device(device),
            device: Some(device),
            mount: None,
        }
    }

    // On a share, whichever folder of it.
    pub fn on_share(key: ShareKey) -> Self {
        Self {
            disk: DiskId::Share(key),
            device: None,
            mount: None,
        }
    }

    // One device id, or one share, which has none.
    pub(crate) fn same_device(&self, other: &Self) -> bool {
        match (self.device, other.device) {
            (Some(first), Some(second)) => first == second,
            _ => self.disk == other.disk,
        }
    }
}

// Whether a file can be renamed between two places, as read: one mount
// where both mounts were read, else one device. A place that could not be
// read changes nothing: counted as one filesystem.
pub(crate) fn one_filesystem(a: Option<&Place>, b: Option<&Place>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => match (a.mount, b.mount) {
            (Some(first), Some(second)) => first == second,
            _ => a.same_device(b),
        },
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(device: u64, mount: Option<u64>) -> Place {
        Place {
            mount,
            ..Place::on_device(device)
        }
    }

    // A rename stays on one mount: two mounts of one device take none, and
    // where a mount is not known the device answers, as before.
    #[test]
    fn a_rename_stays_on_one_mount() {
        let one = |a: &Place, b: &Place| one_filesystem(Some(a), Some(b));
        assert!(!one(&at(44, Some(117)), &at(44, Some(119))));
        assert!(one(&at(44, Some(119)), &at(44, Some(119))));
        assert!(one(&at(44, Some(119)), &at(44, None)));
        assert!(!one(&at(44, Some(119)), &at(45, None)));
        assert!(one(&at(44, None), &at(44, None)));
        assert!(!one(&at(44, None), &at(45, None)));
        assert!(one_filesystem(None, Some(&at(44, Some(1)))));
        assert!(one_filesystem(Some(&at(44, Some(1))), None));
    }
}
