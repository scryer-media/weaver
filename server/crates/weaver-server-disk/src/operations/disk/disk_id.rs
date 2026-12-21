// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which disk a directory lies on.
//
// A disk is told by its device id, except behind a Docker Desktop share,
// where the device id the container reads is the share's: several Mac disks
// answer one device id, and one Mac disk can answer two. There the disk is
// the Mac's, read from the mount record ([`super::host_share`]).

use std::sync::Arc;

// One disk, as accounting, write lanes, admission and room waits count it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DiskId {
    // The device id the OS gives the directory.
    Device(u64),
    // A disk of the Mac behind a Docker Desktop share.
    Mac(MacDisk),
}

// A disk of the Mac that Docker Desktop shares a folder from.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MacDisk {
    // The Mac's own disk: every folder not under `/Volumes`.
    Main,
    // A disk mounted at `/Volumes/<name>`.
    Volume(Arc<str>),
}

// Where a directory lies, as one read of it found: its disk, and the device
// id the OS gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub disk: DiskId,
    pub device: u64,
}

impl Place {
    // A directory on device `device` off any Docker Desktop share: its disk
    // is its device.
    pub fn on_device(device: u64) -> Self {
        Self {
            disk: DiskId::Device(device),
            device,
        }
    }
}

// Whether a file can be renamed between two places, as read: one device
// unless both were read and differ. A place that could not be read changes
// nothing: counted as one filesystem.
pub(crate) fn one_filesystem(a: Option<&Place>, b: Option<&Place>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a.device == b.device,
        _ => true,
    }
}
